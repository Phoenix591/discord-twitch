"""Regression tests for the 2026-12-25 review.

Plain tests, no xfail. Stream ids are decimal and increase. The December 18
fix retired a restored alert when a greater offline id arrived, and it
applied that order to a queued offline whose own online was also queued.
An offline whose online was never held still left an older queued online
eligible, so replay posted a broadcast that had already ended.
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


def test_live_newer_offline_blocks_an_older_held_online(monkeypatch):
    """Online 100 is held. stream.offline for 200 arrives during subscribe.

    The online for 200 was never queued, so the offline did not block 100.
    Replay posted 100, and Helix still listing 100 left that ended alert up.
    """

    async def run():
        client = bot.HybridBot()
        posted = _record_posted_ids(client)

        async def ready():
            await client.event_stream_online(_online("100"))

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


def test_newer_offline_does_not_repost_a_restored_alert_after_replay(monkeypatch):
    """Restore has id 100 and online 100 is also held. Offline 200 arrives live.

    The offline retired the restored alert, then replay posted 100 again
    because 200 was not a held online. Helix still listed 100.
    """
    old = _Msg(100)

    async def run():
        client = bot.HybridBot()
        posted = _record_posted_ids(client)

        async def ready():
            await client.event_stream_online(_online("100"))

        async def restore(initial=False):
            bot.TWITCH_STREAMERS["7"] = "Ada"
            bot.twitch_active_messages["7"] = old
            bot.twitch_active_stream_ids["7"] = "100"

        async def subs():
            await client.event_stream_offline(_offline("200"))

        _startup(monkeypatch, client, ready, restore, [_stream("100")])
        client.setup_twitch_subs = subs
        await client.event_ready()
        return posted

    posted = asyncio.run(run())
    assert posted == []
    assert old.edits == 1
    assert "7" not in bot.twitch_active_messages
    assert "7" not in bot.twitch_active_stream_ids


def test_queued_newer_offline_without_its_online_blocks_an_older_held_stream(
    monkeypatch,
):
    """Offline 200 is queued, then online 100. Online 200 was never held.

    Replay handled the offline while nothing was in memory, recorded
    nothing, then posted 100. Helix still listing 100 kept that alert up.
    """

    async def run():
        client = bot.HybridBot()
        posted = _record_posted_ids(client)

        async def ready():
            await client.event_stream_offline(_offline("200"))
            await client.event_stream_online(_online("100"))

        _startup(monkeypatch, client, ready, _ada, [_stream("100")])
        await client.event_ready()
        return posted

    posted = asyncio.run(run())
    assert posted == []
    assert "7" not in bot.twitch_active_messages
    assert "7" not in bot.twitch_active_stream_ids


def test_newer_offline_blocks_held_online_when_restore_has_an_older_id(
    monkeypatch,
):
    """Restore has id 50. Online 100 is held. Offline 200 arrives during subscribe.

    The offline retired 50 and recorded 50 and 200, but not 100, because
    200 was not a held online. Replay posted 100 and left it up.
    """
    old = _Msg(50)

    async def run():
        client = bot.HybridBot()
        posted = _record_posted_ids(client)

        async def ready():
            await client.event_stream_online(_online("100"))

        async def restore(initial=False):
            bot.TWITCH_STREAMERS["7"] = "Ada"
            bot.twitch_active_messages["7"] = old
            bot.twitch_active_stream_ids["7"] = "50"

        async def subs():
            await client.event_stream_offline(_offline("200"))

        _startup(monkeypatch, client, ready, restore, [_stream("100")])
        client.setup_twitch_subs = subs
        await client.event_ready()
        return posted

    posted = asyncio.run(run())
    assert posted == []
    assert old.edits == 1
    assert "7" not in bot.twitch_active_messages
    assert "7" not in bot.twitch_active_stream_ids


def test_older_live_offline_still_allows_a_newer_held_stream(monkeypatch):
    """Online 200 is held. Offline 150 arrives during subscribe.

    A smaller id is an earlier broadcast. It must not swallow the later
    held online, and Helix listing 200 must keep that alert.
    """

    async def run():
        client = bot.HybridBot()
        posted = _record_posted_ids(client)

        async def ready():
            await client.event_stream_online(_online("200"))

        async def subs():
            await client.event_stream_offline(_offline("150"))

        _startup(monkeypatch, client, ready, _ada, [_stream("200")])
        client.setup_twitch_subs = subs
        await client.event_ready()
        return posted

    posted = asyncio.run(run())
    assert posted == ["200"]
    assert bot.twitch_active_stream_ids["7"] == "200"
    assert "7" in bot.twitch_active_messages
