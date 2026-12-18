"""Regression tests for the 2026-12-18 review.

Plain tests, no xfail. Stream ids are decimal and increase. The December 11
fix used that order for a live offline during subscribe, and for an online
that arrives while a newer id is already stored. A queued offline still
followed arrival order, and a newer offline was ignored whenever memory held
a different id. The startup sweep also compared ids before it took the
broadcaster lock.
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


def test_older_online_after_a_queued_offline_is_not_posted(monkeypatch):
    """Online 200, offline 200, then online 100 are all held at startup.

    Replay retired 200 and then posted 100, because a queued offline did not
    block an older id that sat later in the queue. Helix still listed 100, so
    the sweep left that ended broadcast up.
    """

    async def run():
        client = bot.HybridBot()
        posted = _record_posted_ids(client)

        async def ready():
            await client.event_stream_online(_online("200"))
            await client.event_stream_offline(_offline("200"))
            await client.event_stream_online(_online("100"))

        _startup(monkeypatch, client, ready, _ada, [_stream("100")])
        await client.event_ready()
        return posted

    posted = asyncio.run(run())
    assert posted == ["200"]
    assert "7" not in bot.twitch_active_messages
    assert "7" not in bot.twitch_active_stream_ids


def test_queued_offline_for_a_newer_id_is_not_announced(monkeypatch):
    """Online 100, offline 200, then online 200 are held in that order.

    The offline did not match the id stored for 100, so replay ignored it and
    then posted 200. That broadcast had already ended. Helix still listing
    200 left the alert up.
    """

    async def run():
        client = bot.HybridBot()
        posted = _record_posted_ids(client)

        async def ready():
            await client.event_stream_online(_online("100"))
            await client.event_stream_offline(_offline("200"))
            await client.event_stream_online(_online("200"))

        _startup(monkeypatch, client, ready, _ada, [_stream("200")])
        await client.event_ready()
        return posted

    posted = asyncio.run(run())
    assert posted == ["100"]
    assert "7" not in bot.twitch_active_messages
    assert "7" not in bot.twitch_active_stream_ids


def test_newer_offline_during_subscribe_retires_the_older_alert(monkeypatch):
    """Restore has id 100. stream.offline for 200 arrives during subscribe.

    A different id was treated as stale, so the alert for 100 stayed LIVE.
    Helix still returned 100 and the sweep kept it.
    """
    old = _Msg(100)

    async def run():
        client = bot.HybridBot()
        posted = _record_posted_ids(client)

        async def ready():
            return None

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


def test_queued_offline_still_allows_a_later_broadcast(monkeypatch):
    """Offline 100, then online 200. The later broadcast is the live one.

    Numeric order has to block older ids without swallowing a greater id
    that is still queued. Helix listing 100 must not rewind the stored id.
    """

    async def run():
        client = bot.HybridBot()
        posted = _record_posted_ids(client)

        async def ready():
            await client.event_stream_online(_online("100"))
            await client.event_stream_offline(_offline("100"))
            await client.event_stream_online(_online("200"))

        _startup(monkeypatch, client, ready, _ada, [_stream("100")])
        await client.event_ready()
        return posted

    posted = asyncio.run(run())
    assert posted == ["100", "200"]
    assert bot.twitch_active_stream_ids["7"] == "200"
    assert "7" in bot.twitch_active_messages


def test_sweep_keeps_a_newer_id_stored_while_it_waits_for_the_lock(monkeypatch):
    """The sweep reads the stream id, then waits to take the broadcaster lock.

    delayed_check and stream.online hold that lock across Helix and Discord.
    They can store a newer id before the sweep writes the id it already chose.
    """

    async def no_sync(*args, **kwargs):
        return None

    async def run():
        client = bot.HybridBot()
        msg = _Msg(1)
        bot.TWITCH_STREAMERS["7"] = "Ada"
        bot.twitch_active_messages["7"] = msg
        bot.twitch_active_stream_ids["7"] = "100"
        monkeypatch.setattr(bot, "sync_state_to_dynamodb", no_sync)
        gate = asyncio.Event()

        async def fetch_streams(user_ids=None, first=None):
            gate.set()
            yield _stream("150")

        async def hold_lock():
            async with bot._twitch_lock("7"):
                await gate.wait()
                bot.twitch_active_stream_ids["7"] = "300"

        client.fetch_streams = fetch_streams
        holder = asyncio.create_task(hold_lock())
        await asyncio.sleep(0)
        await client.announce_current_twitch_streams()
        await holder
        return msg

    msg = asyncio.run(run())
    assert bot.twitch_active_stream_ids["7"] == "300"
    assert msg.edits == 0
