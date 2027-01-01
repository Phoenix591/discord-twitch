"""Regression tests for the 2027-01-01 review.

Plain tests, no xfail. Stream ids are decimal and increase. The December 25
fix blocked a held online when a newer offline arrived, even if that newer
online was never queued. An offline with nothing in memory and no held
online still left the Helix sweep free to post the id that had just ended.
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
        posted.append(str(stream_id))
        return await original(s_id, s_login, stream_id, stream_data)

    client._post_twitch_announcement = wrapped
    return posted


async def _ada(initial=False):
    bot.TWITCH_STREAMERS["7"] = "Ada"


def test_live_offline_with_no_alert_is_not_swept_back(monkeypatch):
    """No alert and no held online. stream.offline for 200 arrives during subscribe.

    The offline was not recorded, so Helix still listing 200 posted LIVE
    for a broadcast Twitch had already ended.
    """

    async def run():
        client = bot.HybridBot()
        posted = _record_posted_ids(client)

        async def ready():
            return None

        async def subs():
            await client.event_stream_offline(_offline("200"))

        _startup(monkeypatch, client, ready, _ada, [_stream("200")])
        client.setup_twitch_subs = subs
        await client.event_ready()
        return posted

    posted = asyncio.run(run())
    assert posted == []
    assert "7" not in bot.twitch_active_messages
    assert "7" not in bot.twitch_active_stream_ids


def test_queued_offline_with_no_alert_is_not_swept_back(monkeypatch):
    """Offline 200 is held across restore. No online was queued and nothing
    was restored. Replay retired nothing, and the sweep posted 200 while
    Helix still listed it.
    """

    async def run():
        client = bot.HybridBot()
        posted = _record_posted_ids(client)

        async def ready():
            await client.event_stream_offline(_offline("200"))

        _startup(monkeypatch, client, ready, _ada, [_stream("200")])
        await client.event_ready()
        return posted

    posted = asyncio.run(run())
    assert posted == []
    assert "7" not in bot.twitch_active_messages
    assert "7" not in bot.twitch_active_stream_ids


def test_newer_offline_with_no_alert_does_not_sweep_an_older_helix_id(
    monkeypatch,
):
    """No alert. Offline 200 arrives during subscribe. Helix still lists 100.

    Stream ids increase, so 100 ended when 200 started. The sweep posted 100.
    """

    async def run():
        client = bot.HybridBot()
        posted = _record_posted_ids(client)

        async def ready():
            return None

        async def subs():
            await client.event_stream_offline(_offline("200"))

        _startup(monkeypatch, client, ready, _ada, [_stream("100")])
        client.setup_twitch_subs = subs
        await client.event_ready()
        return posted

    posted = asyncio.run(run())
    assert posted == []
    assert "7" not in bot.twitch_active_messages
    assert "7" not in bot.twitch_active_stream_ids


def test_roster_resubscribe_does_not_sweep_an_offline_with_no_alert(monkeypatch):
    """Removing a channel resubscribes the rest, then asks Helix who is live.

    Ada had no alert in memory. Offline 200 arrived during those subscribe
    calls, and the sweep posted 200 while Helix still listed it.
    """

    async def run():
        bot.TWITCH_STREAMERS["7"] = "Ada"
        bot.TWITCH_STREAMERS["8"] = "Bob"
        client = bot.HybridBot()
        posted = _record_posted_ids(client)
        sent = _Chan()

        async def channel():
            return sent

        async def fetch_streams(user_ids=None, first=None):
            yield _stream("200")

        async def no_sync(*args, **kwargs):
            return None

        async def subscribe(s_id, s_name):
            if s_id == "7":
                await client.event_stream_offline(_offline("200"))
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
        return posted, sent

    posted, sent = asyncio.run(run())
    assert posted == []
    assert sent.sent == []
    assert "7" not in bot.twitch_active_messages
    assert "7" not in bot.twitch_active_stream_ids


def test_offline_with_no_alert_still_sweeps_a_newer_helix_id(monkeypatch):
    """Offline 100 arrives with nothing in memory. Helix lists 200.

    A greater id is a later broadcast and must still be announced.
    """

    async def run():
        client = bot.HybridBot()
        posted = _record_posted_ids(client)

        async def ready():
            return None

        async def subs():
            await client.event_stream_offline(_offline("100"))

        _startup(monkeypatch, client, ready, _ada, [_stream("200")])
        client.setup_twitch_subs = subs
        await client.event_ready()
        return posted

    posted = asyncio.run(run())
    assert posted == ["200"]
    assert bot.twitch_active_stream_ids["7"] == "200"
    assert "7" in bot.twitch_active_messages
