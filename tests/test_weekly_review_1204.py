"""Regression tests for the 2026-12-04 review.

Plain tests, no xfail. The four subscribe-gap tests fail on main until the
fix is merged. The other two already pass and lock the boundaries that fix
has to keep: an offline for a different stream id still lets the held online
replay, and a newer Helix id is still announced after a roster resubscribe.
"""

import asyncio
import datetime
from types import SimpleNamespace

from discord_twitch import bot


def _reset():
    for task in list(bot.twitch_active_tasks.values()):
        if task is not None and not task.done():
            task.cancel()
    bot.twitch_active_messages.clear()
    bot.twitch_active_tasks.clear()
    bot.twitch_active_stream_ids.clear()
    bot.youtube_active_messages.clear()
    bot._twitch_locks.clear()
    bot.TWITCH_STREAMERS.clear()
    bot.YOUTUBE_STREAMERS.clear()
    bot._lease_held = True
    bot._lease_until = 0
    bot._lease_closing = False
    bot._youtube_checks_in_flight.clear()
    for job in bot.scheduler.get_jobs():
        job.remove()


def setup_function():
    _reset()


def teardown_function():
    _reset()


class _Msg:
    def __init__(self, mid):
        self.id = mid
        self.edits = 0
        self.embeds = [
            SimpleNamespace(title="Live", url="https://twitch.tv/ada", image=None)
        ]

    async def edit(self, **kwargs):
        self.edits += 1


class _Chan:
    def __init__(self):
        self.sent = []

    async def send(self, **kwargs):
        msg = _Msg(300 + len(self.sent))
        self.sent.append(kwargs.get("content"))
        return msg


def _stream(stream_id):
    return SimpleNamespace(
        id=stream_id,
        type="live",
        user=SimpleNamespace(id="7", name="ada"),
        title="Live",
        game_name="Chess",
        started_at=datetime.datetime.now(datetime.timezone.utc),
        thumbnail=None,
    )


def _online(stream_id):
    return SimpleNamespace(
        broadcaster=SimpleNamespace(id="7", name="ada"),
        id=stream_id,
        type="live",
    )


def _offline(stream_id):
    return SimpleNamespace(
        broadcaster=SimpleNamespace(id="7", name="ada"), id=stream_id
    )


def _startup(monkeypatch, client, ready, restore, streams):
    async def channel():
        return client._chan

    async def fetch_streams(user_ids=None, first=None):
        for stream in streams:
            yield stream

    async def no_sync(*args, **kwargs):
        return None

    async def noop(*args, **kwargs):
        return None

    client._chan = _Chan()
    client.fetch_streams = fetch_streams
    client.reconcile_streamers = restore
    client.setup_twitch_subs = noop
    client.run_youtube_backfill = noop
    client.maintain_youtube_subs = noop
    monkeypatch.setattr(bot, "discord_channel", channel)
    monkeypatch.setattr(bot, "sync_state_to_dynamodb", no_sync)
    monkeypatch.setattr(bot, "sync_state_from_dynamodb", no_sync)
    monkeypatch.setattr(bot, "ClientSession", lambda *args, **kwargs: client._chan)
    monkeypatch.setattr(bot, "TCPConnector", lambda **kwargs: None)
    monkeypatch.setattr(bot.discord_bot, "wait_until_ready", ready)
    monkeypatch.setattr(bot.autosave_state_task, "is_running", lambda: True)
    monkeypatch.setattr(bot.poll_streamers_task, "is_running", lambda: True)
    monkeypatch.setattr(bot.scheduler, "start", lambda *args, **kwargs: None)


def _record_posted_ids(client):
    posted = []
    original = client._post_twitch_announcement

    async def wrapped(s_id, s_login, stream_id, stream_data):
        posted.append(stream_id)
        return await original(s_id, s_login, stream_id, stream_data)

    client._post_twitch_announcement = wrapped
    return posted


def test_offline_for_deferred_online_is_not_ignored_when_memory_holds_another_stream(
    monkeypatch,
):
    """A held stream.online is replayed after EventSub setup.

    Restore still has the previous broadcast. stream.offline for the held
    id does not match that id, so it was ignored, and replay posted a LIVE
    alert for the broadcast that had just ended. Helix still listing it
    must not bring it back either.
    """
    old = _Msg(100)

    async def run():
        client = bot.HybridBot()

        async def ready():
            await client.event_stream_online(_online("new-stream"))

        async def restore(initial=False):
            bot.TWITCH_STREAMERS["7"] = "Ada"
            bot.twitch_active_messages["7"] = old
            bot.twitch_active_stream_ids["7"] = "old-stream"

        async def subs():
            await client.event_stream_offline(_offline("new-stream"))

        _startup(
            monkeypatch,
            client,
            ready,
            restore,
            [_stream("new-stream")],
        )
        client.setup_twitch_subs = subs
        await client.event_ready()
        return client

    client = asyncio.run(run())
    assert client._chan.sent == []
    assert old.edits == 1
    assert "7" not in bot.twitch_active_messages
    assert "7" not in bot.twitch_active_stream_ids


def test_earlier_held_online_is_not_posted_when_a_later_one_ends(monkeypatch):
    """Two held onlines, then a live offline for the later broadcast.

    The earlier online is an ended stream too: the later one replaced it.
    Replaying it posts LIVE, and the sweep posts it again while Helix still
    lists that id.
    """

    async def run():
        client = bot.HybridBot()
        posted = _record_posted_ids(client)

        async def ready():
            await client.event_stream_online(_online("old-stream"))
            await client.event_stream_online(_online("new-stream"))

        async def restore(initial=False):
            bot.TWITCH_STREAMERS["7"] = "Ada"

        async def subs():
            await client.event_stream_offline(_offline("new-stream"))

        _startup(
            monkeypatch,
            client,
            ready,
            restore,
            [_stream("old-stream")],
        )
        client.setup_twitch_subs = subs
        await client.event_ready()
        return posted

    posted = asyncio.run(run())
    assert posted == []
    assert "7" not in bot.twitch_active_messages
    assert "7" not in bot.twitch_active_stream_ids


def test_deferred_online_does_not_replace_a_newer_live_online(monkeypatch):
    """A live stream.online during subscribe is newer than the held queue.

    Replay used to retire that alert and post the older held broadcast.
    Helix still listing the held id must not replace the live stream id.
    """

    async def run():
        client = bot.HybridBot()
        posted = _record_posted_ids(client)

        async def ready():
            await client.event_stream_online(_online("old-stream"))

        async def restore(initial=False):
            bot.TWITCH_STREAMERS["7"] = "Ada"

        async def subs():
            await client.event_stream_online(_online("new-stream"))

        _startup(
            monkeypatch,
            client,
            ready,
            restore,
            [_stream("old-stream")],
        )
        client.setup_twitch_subs = subs
        await client.event_ready()
        return client, posted

    client, posted = asyncio.run(run())
    assert posted == ["new-stream"]
    assert client._chan.sent == ["🔴 **ada** is LIVE! https://twitch.tv/ada"]
    assert bot.twitch_active_stream_ids["7"] == "new-stream"


def test_reconcile_sweep_does_not_revive_a_stream_that_ended_during_resubscribe(
    monkeypatch,
):
    """Removing a channel resubscribes everyone, then asks Helix who is live.

    A stream.offline during those subscribe calls retires the alert. The
    sweep then posted it again while Helix still returned that stream id.
    """
    old = _Msg(1)

    async def run():
        bot.TWITCH_STREAMERS["7"] = "Ada"
        bot.TWITCH_STREAMERS["8"] = "Bob"
        bot.twitch_active_messages["7"] = old
        bot.twitch_active_stream_ids["7"] = "live-1"
        client = bot.HybridBot()
        sent = _Chan()

        async def channel():
            return sent

        async def fetch_streams(user_ids=None, first=None):
            yield _stream("live-1")

        async def no_sync(*args, **kwargs):
            return None

        async def subscribe(s_id, s_name):
            if s_id == "7":
                await client.event_stream_offline(_offline("live-1"))
            return True

        async def drop(**kwargs):
            return None

        monkeypatch.setattr(bot, "discord_channel", channel)
        monkeypatch.setattr(bot, "sync_state_to_dynamodb", no_sync)
        monkeypatch.setattr(
            bot,
            "_db_get_streamers",
            lambda: [
                {"platform": "twitch", "channel_id": "7", "display_name": "Ada"}
            ],
        )
        client.fetch_streams = fetch_streams
        client._subscribe_twitch = subscribe
        client._drop_our_eventsubs = drop
        await client.reconcile_streamers(initial=False)
        return sent

    sent = asyncio.run(run())
    assert old.edits == 1
    assert sent.sent == []
    assert "7" not in bot.twitch_active_messages
    assert "7" not in bot.twitch_active_stream_ids


def test_unrelated_offline_during_subscribe_still_replays_the_deferred_online(
    monkeypatch,
):
    """An offline for some other stream id must not swallow the held online."""
    old = _Msg(100)

    async def run():
        client = bot.HybridBot()
        posted = _record_posted_ids(client)

        async def ready():
            await client.event_stream_online(_online("new-stream"))

        async def restore(initial=False):
            bot.TWITCH_STREAMERS["7"] = "Ada"
            bot.twitch_active_messages["7"] = old
            bot.twitch_active_stream_ids["7"] = "old-stream"

        async def subs():
            await client.event_stream_offline(_offline("other-stream"))

        _startup(
            monkeypatch,
            client,
            ready,
            restore,
            [_stream("new-stream")],
        )
        client.setup_twitch_subs = subs
        await client.event_ready()
        return posted

    posted = asyncio.run(run())
    assert posted == ["new-stream"]
    assert old.edits == 1
    assert bot.twitch_active_stream_ids["7"] == "new-stream"


def test_reconcile_sweep_announces_a_different_live_stream(monkeypatch):
    """Ending one broadcast during resubscribe still announces the next id."""
    old = _Msg(1)

    async def run():
        bot.TWITCH_STREAMERS["7"] = "Ada"
        bot.TWITCH_STREAMERS["8"] = "Bob"
        bot.twitch_active_messages["7"] = old
        bot.twitch_active_stream_ids["7"] = "live-1"
        client = bot.HybridBot()
        sent = _Chan()

        async def channel():
            return sent

        async def fetch_streams(user_ids=None, first=None):
            yield _stream("live-2")

        async def no_sync(*args, **kwargs):
            return None

        async def subscribe(s_id, s_name):
            if s_id == "7":
                await client.event_stream_offline(_offline("live-1"))
            return True

        async def drop(**kwargs):
            return None

        monkeypatch.setattr(bot, "discord_channel", channel)
        monkeypatch.setattr(bot, "sync_state_to_dynamodb", no_sync)
        monkeypatch.setattr(
            bot,
            "_db_get_streamers",
            lambda: [
                {"platform": "twitch", "channel_id": "7", "display_name": "Ada"}
            ],
        )
        client.fetch_streams = fetch_streams
        client._subscribe_twitch = subscribe
        client._drop_our_eventsubs = drop
        await client.reconcile_streamers(initial=False)
        return sent

    sent = asyncio.run(run())
    assert old.edits == 1
    assert sent.sent == ["🔴 **ada** is LIVE! https://twitch.tv/ada"]
    assert bot.twitch_active_stream_ids["7"] == "live-2"
