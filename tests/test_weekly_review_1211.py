"""Regression tests for the 2026-12-11 review.

Plain tests, no xfail. Twitch stream ids are decimal and increase. The
December 4 sweep ordered broadcasts by arrival instead, so an older id could
hide the stream that was actually live. The numeric cases fail on that
commit. test_newer_live_online_still_beats_an_older_held_stream already
passes there and locks the other direction.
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


def test_older_live_online_does_not_suppress_a_newer_held_stream(monkeypatch):
    """A delayed stream.online for an older id arrives during subscribe.

    The held id is the later broadcast. Treating every live event as newer
    blocked that id, posted the ended one, and left Helix's stale older id
    in place of the stream that was still live.
    """

    async def run():
        client = bot.HybridBot()
        posted = _record_posted_ids(client)

        async def ready():
            await client.event_stream_online(_online("200"))

        async def subs():
            await client.event_stream_online(_online("100"))

        _startup(monkeypatch, client, ready, _ada, [_stream("100")])
        client.setup_twitch_subs = subs
        await client.event_ready()
        return client, posted

    client, posted = asyncio.run(run())
    assert posted == ["200"]
    assert client._chan.sent == ["🔴 **ada** is LIVE! https://twitch.tv/ada"]
    assert bot.twitch_active_stream_ids["7"] == "200"


def test_offline_for_an_older_id_does_not_drop_a_newer_held_stream(monkeypatch):
    """The older online is queued after the newer one, then goes offline.

    Queue position said the later arrival was the later broadcast, so the
    offline retired both and the sweep refused the id Helix still listed.
    """

    async def run():
        client = bot.HybridBot()
        posted = _record_posted_ids(client)

        async def ready():
            await client.event_stream_online(_online("200"))
            await client.event_stream_online(_online("100"))

        async def subs():
            await client.event_stream_offline(_offline("100"))

        _startup(monkeypatch, client, ready, _ada, [_stream("200")])
        client.setup_twitch_subs = subs
        await client.event_ready()
        return posted

    posted = asyncio.run(run())
    assert posted == ["200"]
    assert bot.twitch_active_stream_ids["7"] == "200"


def test_offline_for_a_newer_id_ends_an_older_stream_queued_after_it(monkeypatch):
    """The newer broadcast ends. An older online queued after it must not post.

    Arrival order left that older id eligible, and replay announced a
    broadcast that had already been replaced.
    """

    async def run():
        client = bot.HybridBot()
        posted = _record_posted_ids(client)

        async def ready():
            await client.event_stream_online(_online("200"))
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


def test_ended_older_online_does_not_retire_a_newer_restored_stream(monkeypatch):
    """Restore already has the later broadcast. A held older online then ends.

    Skipping that online retired the restored alert. Helix was still listing
    the older id, so the sweep did not post the stream that was still live.
    """
    old = _Msg(100)

    async def run():
        client = bot.HybridBot()

        async def ready():
            await client.event_stream_online(_online("100"))

        async def restore(initial=False):
            bot.TWITCH_STREAMERS["7"] = "Ada"
            bot.twitch_active_messages["7"] = old
            bot.twitch_active_stream_ids["7"] = "200"

        async def subs():
            await client.event_stream_offline(_offline("100"))

        _startup(monkeypatch, client, ready, restore, [_stream("100")])
        client.setup_twitch_subs = subs
        await client.event_ready()
        return client

    client = asyncio.run(run())
    assert old.edits == 0
    assert client._chan.sent == []
    assert bot.twitch_active_messages["7"] is old
    assert bot.twitch_active_stream_ids["7"] == "200"


def test_older_queued_online_does_not_replace_a_newer_one(monkeypatch):
    """Replay follows the queue. An older id that arrives last must not win.

    Helix still listing that older id must not rewind the stored stream id
    either. The newer broadcast was queued first and is the one still live.
    """

    async def run():
        client = bot.HybridBot()
        posted = _record_posted_ids(client)

        async def ready():
            await client.event_stream_online(_online("200"))
            await client.event_stream_online(_online("100"))

        _startup(monkeypatch, client, ready, _ada, [_stream("100")])
        await client.event_ready()
        return posted

    posted = asyncio.run(run())
    assert posted == ["200"]
    assert bot.twitch_active_stream_ids["7"] == "200"


def test_delayed_check_does_not_rewind_to_an_older_stream_id(monkeypatch):
    """The hourly Helix check was storing whatever id came back.

    A stale listing of the previous broadcast rewrote the live id and the
    embed. A later stream.offline for that old id could then retire the
    broadcast that replaced it.
    """
    old = _Msg(1)
    bot.TWITCH_STREAMERS["7"] = "Ada"
    bot.twitch_active_messages["7"] = old
    bot.twitch_active_stream_ids["7"] = "200"

    async def run():
        client = bot.HybridBot()

        async def fetch_streams(user_ids=None, first=None):
            yield _stream("100")

        async def no_sync(*args, **kwargs):
            return None

        client.fetch_streams = fetch_streams
        monkeypatch.setattr(bot, "sync_state_to_dynamodb", no_sync)
        await client.delayed_check("7", "ada", delay=0)

    asyncio.run(run())
    assert old.edits == 0
    assert bot.twitch_active_stream_ids["7"] == "200"
    assert bot.twitch_active_messages["7"] is old


def test_newer_live_online_still_beats_an_older_held_stream(monkeypatch):
    """A live online with a greater stream id stays up.

    Helix still listing the held older id must not replace it. This is the
    numeric form of the December 4 case and already held on that commit.
    """

    async def run():
        client = bot.HybridBot()
        posted = _record_posted_ids(client)

        async def ready():
            await client.event_stream_online(_online("100"))

        async def subs():
            await client.event_stream_online(_online("200"))

        _startup(monkeypatch, client, ready, _ada, [_stream("100")])
        client.setup_twitch_subs = subs
        await client.event_ready()
        return client, posted

    client, posted = asyncio.run(run())
    assert posted == ["200"]
    assert client._chan.sent == ["🔴 **ada** is LIVE! https://twitch.tv/ada"]
    assert bot.twitch_active_stream_ids["7"] == "200"
