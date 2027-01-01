#!/usr/bin/env python
import asyncio
import logging
import discord
import math
import os
import sys
import datetime
import signal
import socket
import traceback
import xml.etree.ElementTree as ET
from urllib.parse import urlparse
from aiohttp import web, ClientSession, TCPConnector
from discord.ext import tasks
from apscheduler.events import EVENT_JOB_SUBMITTED
from apscheduler.schedulers.asyncio import AsyncIOScheduler
import twitchio
from twitchio.web import AiohttpAdapter
from twitchio.eventsub import StreamOnlineSubscription, StreamOfflineSubscription
import time
import hmac
import hashlib
import secrets
import threading
import uuid

from discord_twitch.config import dynamodb_settings, load_parser
from discord_twitch.dynamo import scan_all

# Import boto3 for DynamoDB access
try:
    import boto3
    from botocore.exceptions import ClientError
except ImportError:
    print("❌ Critical: 'boto3' is missing. Please run: pip install boto3")
    sys.exit(1)

# Setup & Logging
logger = logging.getLogger("Bot")
logger.setLevel(logging.INFO)
formatter = logging.Formatter(
    "%(asctime)s | %(levelname)s | %(name)s | %(message)s", datefmt="%H:%M:%S"
)

# Systemd Journal Handler (stdout). The log file is attached in main(), once
# LogsDirectory= exists. Doing it at import crashes under ProtectSystem=strict.
console_handler = logging.StreamHandler(sys.stdout)
console_handler.setFormatter(formatter)
logger.addHandler(console_handler)

# Global Variables
twitch_bot = None
twitch_active_messages = {}
twitch_active_tasks = {}
twitch_active_stream_ids = {}
youtube_active_messages = {}
# One lock per broadcaster so an online event, an offline event, and the
# hourly updater cannot interleave. asyncio.Lock is not reentrant; do not
# acquire it twice on the same task.
_twitch_locks: dict[str, asyncio.Lock] = {}

_YOUTUBE_TOPIC_PREFIXES = (
    "https://www.youtube.com/xml/feeds/videos.xml?channel_id=",
    "http://www.youtube.com/xml/feeds/videos.xml?channel_id=",
)


def _twitch_lock(s_id: str) -> asyncio.Lock:
    lock = _twitch_locks.get(s_id)
    if lock is None:
        lock = asyncio.Lock()
        _twitch_locks[s_id] = lock
    return lock


def youtube_topic_channel(topic: str) -> str | None:
    """Channel id from a YouTube WebSub topic, or None when it is not one."""
    if not topic:
        return None
    for prefix in _YOUTUBE_TOPIC_PREFIXES:
        if topic.startswith(prefix):
            channel_id = topic[len(prefix) :].strip()
            break
    else:
        return None
    if not channel_id or any(char in channel_id for char in "/&?#"):
        return None
    return channel_id


def youtube_verification_challenge(
    mode: str, topic: str, challenge: str, streamers: dict
) -> str | None:
    """Echo the hub challenge only for an intent this process actually wants.

    WebSub uses the same GET for subscribe and unsubscribe. Confirming every
    challenge lets anyone unsubscribe a tracked channel at the hub, and the
    renewal loop may not notice for days.
    """
    if not challenge or mode not in ("subscribe", "unsubscribe"):
        return None
    channel_id = youtube_topic_channel(topic)
    if not channel_id:
        return None
    tracked = channel_id in streamers
    if (mode == "subscribe" and tracked) or (mode == "unsubscribe" and not tracked):
        return challenge
    return None


def youtube_broadcast_ended(data) -> bool | None:
    """True when YouTube says the broadcast is over, False when it is still on.

    None means the response was missing or inconclusive. A single empty body
    must not flip a live announcement to "stream ended".
    """
    if not data:
        return None
    snippet = data.get("snippet") or {}
    content = snippet.get("liveBroadcastContent")
    actual_end = (data.get("liveStreamingDetails") or {}).get("actualEndTime")
    if content == "live":
        return False
    if content == "upcoming" and not actual_end:
        return False
    if actual_end or content == "none":
        return True
    return None


# misfire_grace_time of 1 second drops date jobs that are already due when start()
# runs. None means run them no matter how late they are.
scheduler = AsyncIOScheduler(
    job_defaults={"misfire_grace_time": None, "coalesce": True}
)
YOUTUBE_WEBHOOK_SECRET = ""
TWITCH_EVENTSUB_SECRET = ""
# True when secret.cfg omitted the value and this process minted one.
# A minted EventSub secret cannot verify subscriptions signed with the old one.
TWITCH_EVENTSUB_SECRET_GENERATED = False
YOUTUBE_WEBHOOK_SECRET_GENERATED = False
_sync_lock = asyncio.Lock()

# One row in the existing state table. A spot instance can be killed with no
# time to unlock, so ownership is the expires_at timestamp. close() deletes
# the row when it gets the chance; a dead process just waits out the TTL.
INSTANCE_ID = str(uuid.uuid4())
LEASE_VIDEO_ID = "lease"
LEASE_TTL_SECONDS = 60
LEASE_RENEW_SECONDS = 15
_lease_held = False
# Unix time when the lease we last confirmed will lapse. 0 means the flag was
# set without a deadline (tests, or a process that has not acquired yet).
_lease_until = 0
# Renew runs in a thread. close() can cancel that task without stopping the
# thread, so the update and the delete have to take this lock. Once close()
# starts the delete, a late renew must not write the row back.
_lease_lock = threading.Lock()
_lease_closing = False


def _lease_write_allowed() -> bool:
    """False once the last confirmed lease has lapsed.

    A failed renew used to leave _lease_held True, so this process kept
    overwriting DynamoDB after another instance was allowed to take the row.
    """
    global _lease_held
    if not _lease_held:
        return False
    if _lease_until and time.time() >= _lease_until:
        _lease_held = False
        logger.warning(
            "State lease expired locally; skipping DynamoDB writes until it is renewed."
        )
        return False
    return True


# Sniper date jobs leave the scheduler before the coroutine runs. A sync during
# the YouTube request would otherwise delete that premiere, and a restart before
# the next sync would not bring it back. Values are state-table keys (yt_<id>).
_youtube_checks_in_flight: set[str] = set()


def _hold_submitted_sniper(event) -> None:
    """Keep a premiere row across the gap after its date job leaves the store.

    _process_jobs removes a one-shot job, then dispatches EVENT_JOB_SUBMITTED,
    and only then returns to the event loop. The coroutine was queued with
    create_task and cannot run until that callback finishes. A state sync on
    the next turn would otherwise see neither the job nor an in-flight check
    and delete the premiere.
    """
    job_id = event.job_id
    if isinstance(job_id, str) and job_id.startswith("yt_") and not job_id.startswith(
        "yt_monitor_"
    ):
        _youtube_checks_in_flight.add(job_id)


scheduler.add_listener(_hold_submitted_sniper, EVENT_JOB_SUBMITTED)


def _release_youtube_check(video_id: str) -> None:
    """Stop protecting a sniper row so the next sync can delete it."""
    _youtube_checks_in_flight.discard(f"yt_{video_id}")


# Config Placeholders
DYNAMODB_REGION = "us-east-1"
DYNAMODB_TABLE_NAME = ""
STREAMERS_TABLE_NAME = "discord-twitch-streamers"
DISCORD_TOKEN = ""
DISCORD_CHANNEL_ID = 0
TWITCH_CLIENT_ID = ""
TWITCH_CLIENT_SECRET = ""
YOUTUBE_API_KEY = ""
YOUTUBE_BACKFILL_CHECK = 2
# videos.list calls started together by one backfill.
_YOUTUBE_BACKFILL_CONCURRENCY = 2
SERVER_DOMAIN = ""
PUBLIC_URL = ""
LOCAL_PORT = 8080
TWITCH_STREAMERS = {}
YOUTUBE_STREAMERS = {}
INTERNAL_API_SECRET = ""


# Discord Bot Setup
class DiscordTwitchBot(discord.Client):
    def __init__(self):
        super().__init__(intents=discord.Intents.default())
        self._sigterm = False
        self._lease_task: asyncio.Task | None = None

    async def setup_hook(self) -> None:
        # systemd stop sends SIGTERM. The default action kills the process
        # before close() can write DynamoDB. asyncio.run only maps SIGINT.
        loop = asyncio.get_running_loop()
        try:
            loop.add_signal_handler(signal.SIGTERM, self._on_sigterm)
        except NotImplementedError:
            logger.warning(
                "SIGTERM handler is unavailable; a service stop will not save state."
            )
        if twitch_bot:
            # main() acquires before run(). This covers a start that skipped it.
            if not _lease_held:
                await wait_for_lease()
            self._lease_task = asyncio.create_task(_renew_state_lease())
            self.loop.create_task(twitch_bot.start())

    def _on_sigterm(self) -> None:
        if self._sigterm:
            return
        self._sigterm = True
        logger.info("SIGTERM received. Saving state and shutting down.")
        asyncio.create_task(self.close())

    async def close(self):
        logger.info("🛑 Received shutdown signal. Saving state...")
        _stop_background_tasks()
        lease_task = self._lease_task
        if lease_task is not None and not lease_task.done():
            lease_task.cancel()
            try:
                await lease_task
            except asyncio.CancelledError:
                pass
        try:
            await sync_state_to_dynamodb()
        except Exception as e:
            logger.error(f"Error saving state on shutdown: {e}")
        # Optional. A killed process leaves the row and the next one takes it
        # after expires_at.
        await asyncio.to_thread(_release_lease)

        if twitch_bot:
            logger.info("🛑 Shutting down Twitch Bot...")
            try:
                await twitch_bot.close()
            except Exception as e:
                logger.error(f"Error closing Twitch bot: {e}")

        logger.info("🛑 Shutting down Scheduler...")
        try:
            scheduler.shutdown(wait=False)
        except Exception as e:
            logger.error(f"Error closing scheduler: {e}")

        logger.info("🛑 Shutting down Discord Bot...")
        try:
            await super().close()
        except Exception as e:
            logger.error(f"Error closing Discord bot: {e}")

        logger.info("👋 Exiting successfully (End of close sequence)")


# Create the global instance using the new class
discord_bot = DiscordTwitchBot()


def load_config():
    global DISCORD_TOKEN, DISCORD_CHANNEL_ID, TWITCH_CLIENT_ID, TWITCH_CLIENT_SECRET
    global YOUTUBE_API_KEY, YOUTUBE_BACKFILL_CHECK
    global DYNAMODB_TABLE_NAME, DYNAMODB_REGION, STREAMERS_TABLE_NAME
    global SERVER_DOMAIN, PUBLIC_URL, LOCAL_PORT
    global TWITCH_STREAMERS, YOUTUBE_STREAMERS, INTERNAL_API_SECRET
    global YOUTUBE_WEBHOOK_SECRET, TWITCH_EVENTSUB_SECRET
    global TWITCH_EVENTSUB_SECRET_GENERATED, YOUTUBE_WEBHOOK_SECRET_GENERATED

    config, secret_path = load_parser()
    logger.info(f"🔒 Loading secrets from: {secret_path}")

    DISCORD_TOKEN = config["discord"]["token"]
    DISCORD_CHANNEL_ID = int(config["discord"]["channelid"])
    TWITCH_CLIENT_ID = config["twitch"]["clientid"]
    TWITCH_CLIENT_SECRET = config["twitch"]["clientsecret"]
    YOUTUBE_API_KEY = (
        config["youtube"].get("api_key", "") if "youtube" in config else ""
    )
    YOUTUBE_BACKFILL_CHECK = (
        int(config["youtube"].get("backfill_check", 2)) if "youtube" in config else 2
    )
    DYNAMODB_REGION, DYNAMODB_TABLE_NAME, STREAMERS_TABLE_NAME = dynamodb_settings(
        config
    )
    SERVER_DOMAIN = config["server"]["domain"]
    PUBLIC_URL = config["server"]["public_url"]
    LOCAL_PORT = int(config["server"]["port"])
    INTERNAL_API_SECRET = config["server"]["internal_api_secret"]

    yt_secret = ""
    tw_secret = ""
    if "youtube" in config:
        yt_secret = config["youtube"].get("webhook_secret", "").strip()
    if "twitch" in config:
        tw_secret = config["twitch"].get("eventsub_secret", "").strip()
    if tw_secret and not 10 <= len(tw_secret) <= 100:
        raise ValueError(
            "twitch eventsub_secret must be between 10 and 100 characters "
            f"(got {len(tw_secret)})"
        )
    TWITCH_EVENTSUB_SECRET_GENERATED = not bool(tw_secret)
    YOUTUBE_WEBHOOK_SECRET_GENERATED = not bool(yt_secret)
    YOUTUBE_WEBHOOK_SECRET = yt_secret or secrets.token_hex(32)
    TWITCH_EVENTSUB_SECRET = tw_secret or secrets.token_hex(32)
    if not tw_secret:
        logger.info("No EventSub secret in config; generated one for this process.")
    if not yt_secret:
        logger.info(
            "No YouTube webhook secret in config; generated one for this process."
        )


async def restore_twitch_state(
    bot_instance, channel, s_id, login, msg_id, stream_id=""
):
    if s_id not in twitch_active_messages:
        twitch_active_messages[s_id] = msg_id
    try:
        msg = await channel.fetch_message(msg_id)
        twitch_active_messages[s_id] = msg
        if stream_id:
            twitch_active_stream_ids[s_id] = stream_id
        twitch_active_tasks[s_id] = asyncio.create_task(
            bot_instance.delayed_check(s_id, login, delay=0)
        )
    except discord.NotFound:
        # Message was deleted. Drop the lock so the live sweep can post again.
        twitch_active_messages.pop(s_id, None)
        twitch_active_stream_ids.pop(s_id, None)
    except Exception as e:
        logger.error(f"Failed to fetch twitch message {msg_id}: {e}")
        twitch_active_tasks[s_id] = asyncio.create_task(
            bot_instance.delayed_check(s_id, login, delay=0)
        )


async def restore_youtube_state(bot_instance, channel, vid, msg_id):
    if vid not in youtube_active_messages:
        youtube_active_messages[vid] = msg_id

    try:
        msg = await channel.fetch_message(msg_id)
        youtube_active_messages[vid] = msg
        bot_instance.schedule_youtube_monitor(vid, immediate=True)
    except discord.NotFound:
        # Message was deleted. Keep the id so we do not announce it again,
        # and still watch for the stream ending.
        bot_instance.schedule_youtube_monitor(vid, immediate=True)
    except Exception as e:
        logger.error(f"Failed to fetch youtube message {msg_id}: {e}")
        bot_instance.schedule_youtube_monitor(vid, immediate=True)


# --- Helper functions for background threads ---
def _dynamodb_table(name):
    dynamodb = boto3.resource("dynamodb", region_name=DYNAMODB_REGION)
    return dynamodb.Table(name)


def _db_get_streamers():
    try:
        return scan_all(_dynamodb_table(STREAMERS_TABLE_NAME))
    except Exception as e:
        logger.error(f"Failed to fetch streamers from DB: {e}")
        return None  # Return None on failure to prevent accidental un-subscribes


def _db_scan():
    return scan_all(_dynamodb_table(DYNAMODB_TABLE_NAME))


def _db_push(jobs_data, tw_data, yt_data, pending_ids=None):
    table = _dynamodb_table(DYNAMODB_TABLE_NAME)
    db_items = scan_all(table)
    active_db_keys = set()
    pending_ids = pending_ids or set()

    # Using batch_writer handles throttling and groups requests automatically!
    with table.batch_writer() as batch:
        for db_key, stime in jobs_data.items():
            active_db_keys.add(db_key)
            batch.put_item(Item={"video_id": db_key, "scheduled_time": stime})

        for db_key, item_data in tw_data.items():
            active_db_keys.add(db_key)
            batch.put_item(Item=item_data)

        for db_key, item_data in yt_data.items():
            active_db_keys.add(db_key)
            batch.put_item(Item=item_data)

        for item in db_items:
            video_id = item["video_id"]
            if video_id == LEASE_VIDEO_ID:
                continue
            if video_id not in active_db_keys and video_id not in pending_ids:
                batch.delete_item(Key={"video_id": video_id})


def _helix_stream_is_live(stream):
    # Helix uses "live", or "" when the type could not be determined.
    return getattr(stream, "type", "live") in ("live", "")


async def discord_channel():
    channel = discord_bot.get_channel(DISCORD_CHANNEL_ID)
    if channel:
        return channel
    try:
        return await discord_bot.fetch_channel(DISCORD_CHANNEL_ID)
    except Exception as e:
        logger.error(f"❌ Could not fetch Discord channel: {e}")
        return None


# --- Main Async Sync Functions ---
def _queue_restored_item(bot_instance, channel, item, now, restore_tasks) -> None:
    """Parse one state row into a scheduler job or a message restore."""
    db_key = item["video_id"]
    if db_key == LEASE_VIDEO_ID:
        return

    if db_key.startswith("ytlive_"):
        vid = db_key[7:]
        msg_id = int(item.get("message_id", 0))
        if msg_id:
            restore_tasks.append(
                restore_youtube_state(bot_instance, channel, vid, msg_id)
            )
    elif db_key.startswith("yt_"):
        vid = db_key[3:]
        s_time = datetime.datetime.fromisoformat(item["scheduled_time"])
        if s_time < now - datetime.timedelta(
            days=2
        ) or s_time > now + datetime.timedelta(days=45):
            return
        run_date = s_time - datetime.timedelta(minutes=3)
        if run_date < now:
            run_date = now + datetime.timedelta(seconds=5)
        bot_instance.schedule_youtube_sniper(vid, s_time, run_date)
    elif db_key.startswith("tw_"):
        s_id = db_key[3:]
        login = item.get("login", "")
        msg_id = int(item.get("message_id", 0))
        stream_id = item.get("stream_id", "")
        if msg_id:
            restore_tasks.append(
                restore_twitch_state(
                    bot_instance, channel, s_id, login, msg_id, stream_id
                )
            )


async def sync_state_from_dynamodb(bot_instance):
    try:
        logger.info("☁️  Downloading state from DynamoDB...")
        items = await asyncio.to_thread(_db_scan)
        now = datetime.datetime.now(datetime.timezone.utc)

        # 1. Bypass the cache to guarantee we get the channel
        channel = await discord_channel()
        if not channel:
            logger.error("❌ Critical Error: Could not fetch Discord channel")
            return  # Abort sync! Do not proceed with an empty memory state!

        # 2. Collect all restoration tasks so we can wait for them
        restore_tasks = []

        for item in items:
            # One corrupt row used to abort the whole restore. The rows that
            # never made it into memory were then deleted by the next sync.
            try:
                _queue_restored_item(bot_instance, channel, item, now, restore_tasks)
            except Exception:
                logger.exception(
                    "Skipping unreadable state item %s", item.get("video_id")
                )

        # 3. Wait for ALL Discord messages to be fetched into memory before proceeding
        if restore_tasks:
            results = await asyncio.gather(*restore_tasks, return_exceptions=True)
            for result in results:
                if isinstance(result, BaseException):
                    logger.error(f"Failed to restore an item: {result}")

        logger.info(f"✅ State loaded from DynamoDB. Restored {len(items)} items.")
        await sync_state_to_dynamodb()
    except Exception as e:
        logger.error(f"❌ Failed to load state from DynamoDB: {e}")


async def sync_state_to_dynamodb():
    if not _lease_write_allowed():
        logger.info(
            "Skipping DynamoDB sync; this process does not hold the state lease."
        )
        return
    async with _sync_lock:
        if not _lease_write_allowed():
            logger.info(
                "Skipping DynamoDB sync; this process does not hold the state lease."
            )
            return
        try:
            # Snapshot with no await. Placeholder 0 is an in-flight send, and a
            # bare message id has not been fetched yet. Keep the existing row
            # instead of overwriting login / stream id with placeholders.
            jobs_data = {}
            for job in scheduler.get_jobs():
                if job.id.startswith("yt_") and not job.id.startswith("yt_monitor_"):
                    try:
                        jobs_data[f"yt_{job.args[0]}"] = job.args[1].isoformat()
                    except IndexError:
                        pass

            # Copy. A sniper can leave the set while the write is in flight.
            pending_ids = set(_youtube_checks_in_flight)
            tw_data = {}
            for s_id, msg in list(twitch_active_messages.items()):
                if msg is None or msg == 0 or isinstance(msg, int):
                    pending_ids.add(f"tw_{s_id}")
                    continue

                m_id = str(msg.id)
                login = "Unknown"
                if msg.embeds and msg.embeds[0].url:
                    login = msg.embeds[0].url.split("/")[-1].lower()

                tw_data[f"tw_{s_id}"] = {
                    "video_id": f"tw_{s_id}",
                    "message_id": m_id,
                    "login": login,
                    "stream_id": twitch_active_stream_ids.get(s_id, ""),
                }

            yt_data = {}
            for vid, msg in list(youtube_active_messages.items()):
                if msg is None or msg == 0:
                    pending_ids.add(f"ytlive_{vid}")
                    continue

                if isinstance(msg, int):
                    m_id = str(msg)
                else:
                    m_id = str(msg.id)

                yt_data[f"ytlive_{vid}"] = {
                    "video_id": f"ytlive_{vid}",
                    "message_id": m_id,
                }
            # close() cancels autosave, which is often inside this write, then
            # syncs again. Cancellation drops the lock while the thread is
            # still in batch_writer, so the two writes delete each other's rows.
            # Finish the in-flight write before releasing the lock.
            push = asyncio.create_task(
                asyncio.to_thread(_db_push, jobs_data, tw_data, yt_data, pending_ids)
            )
            try:
                await asyncio.shield(push)
            except asyncio.CancelledError:
                try:
                    await push
                except Exception:
                    logger.exception("DynamoDB sync failed during cancellation")
                raise
            logger.info("☁️  State synced to DynamoDB.")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(f"❌ DynamoDB Sync failed: {e}")


def _acquire_or_renew_lease() -> bool:
    """Take or extend the state lease. An expired row can be taken in place."""
    global _lease_held, _lease_until
    with _lease_lock:
        # close() sets this before deleting. A renew thread that was already
        # past task.cancel() would otherwise recreate the row afterward.
        if _lease_closing:
            return False
        now = int(time.time())
        table = _dynamodb_table(DYNAMODB_TABLE_NAME)
        try:
            table.update_item(
                Key={"video_id": LEASE_VIDEO_ID},
                UpdateExpression="SET #owner = :o, expires_at = :e",
                ConditionExpression=(
                    "attribute_not_exists(expires_at) OR expires_at < :now OR #owner = :o"
                ),
                ExpressionAttributeNames={"#owner": "owner"},
                ExpressionAttributeValues={
                    ":o": INSTANCE_ID,
                    ":e": now + LEASE_TTL_SECONDS,
                    ":now": now,
                },
            )
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code")
            if code == "ConditionalCheckFailedException":
                _lease_held = False
                _lease_until = 0
                return False
            raise
        _lease_held = True
        _lease_until = now + LEASE_TTL_SECONDS
        return True


async def wait_for_lease() -> None:
    """Block until this process owns the state lease."""
    while True:
        try:
            if await asyncio.to_thread(_acquire_or_renew_lease):
                logger.info("State lease acquired.")
                return
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("State lease acquire failed")
        logger.info("State lease held by another instance; waiting for it to expire.")
        await asyncio.sleep(LEASE_RENEW_SECONDS)


async def _renew_state_lease() -> None:
    """Keep the lease alive. A lost lease is retried after the other owner expires."""
    while not discord_bot.is_closed():
        try:
            held = await asyncio.to_thread(_acquire_or_renew_lease)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("State lease renew failed")
            # A timeout does not extend the row. Stop writing once the last
            # confirmed deadline has passed so a replacement can take it.
            _lease_write_allowed()
        else:
            if not held:
                logger.warning(
                    "State lease is held by another instance; "
                    "this process will not write state until it expires."
                )
        try:
            await asyncio.sleep(LEASE_RENEW_SECONDS)
        except asyncio.CancelledError:
            raise


def _release_lease() -> None:
    """Delete our lease row. A missing lease, or one we do not hold, is a no-op."""
    global _lease_held, _lease_until, _lease_closing
    with _lease_lock:
        _lease_closing = True
        if not _lease_held:
            return
        try:
            table = _dynamodb_table(DYNAMODB_TABLE_NAME)
            table.delete_item(
                Key={"video_id": LEASE_VIDEO_ID},
                # "owner" is a reserved word. A bare name raises ValidationException
                # and the next process waits out the TTL after every graceful stop.
                ConditionExpression="#owner = :o",
                ExpressionAttributeNames={"#owner": "owner"},
                ExpressionAttributeValues={":o": INSTANCE_ID},
            )
        except Exception:
            logger.exception(
                "Failed to release state lease; it will expire on its own."
            )
        finally:
            _lease_held = False
            _lease_until = 0


def _drop_unused_oauth_routes(router) -> None:
    """Remove the OAuth routes twitchio mounts and this bot does not serve."""
    for resource in list(router.resources()):
        path = resource.get_info().get("path")
        if path not in {"/oauth", "/oauth/callback"}:
            continue
        router.unindex_resource(resource)
        router._resources.remove(resource)


class EventSubAdapter(AiohttpAdapter):
    """AiohttpAdapter that drops an EventSub id when the signature check fails.

    twitchio records the message id before verifying the HMAC. Twitch retries
    that same id after a non-2xx response, so a bad signature would make the
    genuine retry look like a duplicate.
    """

    async def eventsub_callback(self, request: web.Request) -> web.Response:
        message_id = request.headers.get("Twitch-Eventsub-Message-Id")
        response = await super().eventsub_callback(request)
        if response.status != 400 or not message_id:
            return response
        if "Failed to verify" not in (response.text or ""):
            return response
        try:
            self._responded.remove(message_id)
        except ValueError:
            pass
        return response

    async def run(self, host: str | None = None, port: int | None = None) -> None:
        await super().run(host=host, port=port)
        self._restore_shutdown_signals()

    def _restore_shutdown_signals(self) -> None:
        """Put our shutdown handler back after the web server binds.

        AiohttpAdapter.run() installs AppRunner(handle_signals=True), which
        replaces SIGTERM and SIGINT with a handler that raises SystemExit(1).
        main() only treats KeyboardInterrupt as a clean stop, so systemd's
        Restart=on-failure starts the bot again. The raise also cancels every
        task, racing Discord close() against the Twitch client's own close().
        """
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(sig, discord_bot._on_sigterm)
            except NotImplementedError:
                logger.warning(
                    "Signal handlers are unavailable; a service stop will not save state."
                )
                return


def _stream_event_key(payload) -> tuple[str, str] | None:
    """(broadcaster id, stream id) from a stream.online or stream.offline payload."""
    broadcaster = getattr(payload, "broadcaster", None)
    s_id = str(getattr(broadcaster, "id", "") or "")
    stream_id = str(getattr(payload, "id", "") or "")
    if not s_id or not stream_id:
        return None
    return s_id, stream_id


def _deferred_online_order(queued) -> list[tuple[str, str]]:
    """Stream ids whose stream.online is still waiting, in arrival order."""
    found: list[tuple[str, str]] = []
    for kind, payload in queued:
        if kind != "online":
            continue
        key = _stream_event_key(payload)
        if key:
            found.append(key)
    return found


def _broadcast_is_newer(stream_id: str, than: str) -> bool | None:
    """True when stream_id is a later Twitch broadcast than `than`.

    Stream ids are decimal and increase. None means one of them is not, and
    the caller keeps arrival order instead of guessing.
    """

    def rank(value: str) -> int | None:
        text = str(value or "")
        if not text.isdigit():
            return None
        return int(text)

    left = rank(stream_id)
    right = rank(than)
    if left is None or right is None:
        return None
    return left > right


# Main Hybrid Bot Class
class HybridBot(twitchio.Client):
    def __init__(self) -> None:
        # Listen on the path Twitch is told to call. An empty path keeps
        # twitchio's /callback default.
        public_path = urlparse(PUBLIC_URL).path.rstrip("/") or None
        self.web_adapter = EventSubAdapter(
            host="0.0.0.0",
            port=LOCAL_PORT,
            domain=SERVER_DOMAIN,
            eventsub_secret=TWITCH_EVENTSUB_SECRET,
            eventsub_path=public_path,
        )
        self.session = None
        self._twitch_sub_failed: set[str] = set()
        self._youtube_wake = asyncio.Event()
        self._youtube_maint_task: asyncio.Task | None = None
        # Client.start binds the webhook server before event_ready restores
        # state. Hold notifications until that restore finishes.
        self._startup_hold = False
        self._startup_ready = asyncio.Event()
        self._startup_ready.set()
        self._deferred: list[tuple] = []
        self._defer_lock = asyncio.Lock()
        self._deferred_tasks: set[asyncio.Task] = set()
        # Stream ids retired between restore and the startup sweep. That sweep
        # must not announce them again while Helix still lists them.
        self._startup_offline_ids: set[tuple[str, str]] = set()
        self._record_startup_offlines = False
        # Online events held across restore. An offline for a later broadcast
        # ends these. Ids that are not decimal still use arrival order.
        self._startup_deferred_online_ids: set[tuple[str, str]] = set()
        self._startup_deferred_online_order: list[tuple[str, str]] = []
        # Deferred onlines an offline already invalidated. A greater numeric
        # id is a later broadcast, including one queued after the offline.
        self._startup_blocked_onlines: set[tuple[str, str]] = set()
        # Stream ids announced by a live event after the hold, before replay.
        # A greater numeric id is a later broadcast than the deferred queue.
        self._startup_live_online_ids: set[tuple[str, str]] = set()
        super().__init__(
            client_id=TWITCH_CLIENT_ID,
            client_secret=TWITCH_CLIENT_SECRET,
            adapter=self.web_adapter,
        )

        if hasattr(self.web_adapter, "router"):
            path = urlparse(PUBLIC_URL).path.rstrip("/")
            route = path + "/youtube"
            self.web_adapter.router.add_post(route, self.youtube_webhook_handler)
            self.web_adapter.router.add_get(route, self.youtube_webhook_handler)
            logger.info(f"✅ Registered YouTube Route: {route}")
            self.web_adapter.router.add_post(
                "/internal/takeover", self.internal_takeover_handler
            )
            logger.info(f"Registered takeover handler")
            _drop_unused_oauth_routes(self.web_adapter.router)

    async def start(self, *args, **kwargs):
        # The HTTP server accepts EventSub and WebSub before event_ready runs.
        # Hold those notifications until restore has the previous alerts in memory.
        self._startup_hold = True
        self._startup_ready.clear()
        await super().start(*args, **kwargs)

    async def _defer_startup(self, kind: str, payload) -> bool:
        """Queue one notification when startup restore has not finished.

        True means the caller should not handle it now. event_ready replays
        the queue after the state table is back in memory.
        """
        if not self._startup_hold:
            return False
        async with self._defer_lock:
            if not self._startup_hold:
                return False
            self._deferred.append((kind, payload))
            return True

    def _track_task(self, coro) -> None:
        """Keep a create_task result alive until it finishes.

        The event loop only holds a weak reference. A deferred YouTube check
        that nothing else references can be collected before it runs.
        """
        task = asyncio.create_task(coro)
        self._deferred_tasks.add(task)
        task.add_done_callback(self._deferred_tasks.discard)

    async def _deferred_youtube(self, video_id: str) -> None:
        try:
            await self.initial_youtube_check(video_id)
        except Exception:
            logger.exception("Deferred youtube notification failed")

    async def _replay_deferred(self, queued) -> None:
        if not queued:
            return
        logger.info("Replaying %s notification(s) held during startup.", len(queued))
        for kind, payload in queued:
            try:
                if kind == "online":
                    key = _stream_event_key(payload)
                    # A live offline during subscribe already retired this
                    # broadcast. Replaying the older online would post it again.
                    if key and key in self._startup_blocked_onlines:
                        logger.info(
                            "   ℹ️ Skipping deferred online for %s stream %s; "
                            "it went offline during startup",
                            key[0],
                            key[1],
                        )
                        await self._drop_alert_replaced_by_ended_online(
                            key[0], key[1]
                        )
                        continue
                    await self.event_stream_online(payload, from_replay=True)
                elif kind == "offline":
                    # Queued and live offlines share numeric stream order.
                    await self.event_stream_offline(payload, from_replay=True)
                elif kind == "youtube":
                    video_id, channel_id = payload
                    # Same filter as the live webhook. Channels are loaded
                    # during the restore this queue was waiting on.
                    # Do not await the check here. videos.list would sit in
                    # front of the rest of the queue and the live sweep.
                    if video_id and channel_id in YOUTUBE_STREAMERS:
                        self._track_task(self._deferred_youtube(video_id))
            except Exception:
                logger.exception("Deferred %s notification failed", kind)

    async def event_ready(self) -> None:
        logger.info(f"✅ Hybrid Bot Listening on {LOCAL_PORT} (IPv4)")
        conn = TCPConnector(family=socket.AF_INET)
        self.session = ClientSession(connector=conn)

        # start() already holds, including the gap before this task runs.
        # Setting it again covers an event_ready that did not come from start().
        self._startup_hold = True
        self._startup_ready.clear()
        try:
            await discord_bot.wait_until_ready()
            await self.reconcile_streamers(initial=True)
            await sync_state_from_dynamodb(self)
        finally:
            async with self._defer_lock:
                self._startup_hold = False
                queued = self._deferred
                self._deferred = []
            # Offlines from here until the sweep must not be undone by Helix.
            # Remember which onlines are still queued so an offline that
            # arrives during subscribe can invalidate them. They are not in
            # memory yet, so an empty alert slot would miss that offline.
            self._startup_deferred_online_order = _deferred_online_order(queued)
            self._startup_deferred_online_ids = set(self._startup_deferred_online_order)
            self._record_startup_offlines = True
            # Verification GETs are blocked on this event. Restore has the
            # streamer list now, so they can be answered before replay.
            self._startup_ready.set()
            # Inside finally so a restore error cannot drop the queue. Due
            # snipers and EventSub setup run before replay, so a videos.list
            # or a Helix retry in a held notification cannot delay them.
            try:
                if not scheduler.running:
                    scheduler.start()
                try:
                    await self.setup_twitch_subs()
                finally:
                    await self._replay_deferred(queued)
                await self.announce_current_twitch_streams()
            finally:
                self._record_startup_offlines = False
                self._startup_offline_ids.clear()
                self._startup_deferred_online_ids.clear()
                self._startup_deferred_online_order.clear()
                self._startup_blocked_onlines.clear()
                self._startup_live_online_ids.clear()
        await self.run_youtube_backfill()
        self._youtube_maint_task = asyncio.create_task(self.maintain_youtube_subs())
        if not autosave_state_task.is_running():
            autosave_state_task.start()
        if not poll_streamers_task.is_running():
            poll_streamers_task.start()

    async def close(self):
        if self.session:
            await self.session.close()
        await super().close()

    def schedule_youtube_sniper(self, video_id, scheduled_time, run_time):
        scheduler.add_job(
            self.check_youtube_status,
            "date",
            run_date=run_time,
            args=[video_id, scheduled_time],
            id=f"yt_{video_id}",
            replace_existing=True,
        )

    def schedule_youtube_monitor(self, video_id, immediate=False):
        kwargs = {}
        if immediate:
            # A restored interval otherwise waits the full 30 minutes.
            kwargs["next_run_time"] = datetime.datetime.now(datetime.timezone.utc)
        scheduler.add_job(
            self.check_youtube_offline,
            "interval",
            minutes=30,
            args=[video_id],
            id=f"yt_monitor_{video_id}",
            replace_existing=True,
            **kwargs,
        )

    async def _youtube_hub(self, mode, channel_id):
        if not self.session:
            return False, "HTTP session is not open"
        data = {
            "hub.mode": mode,
            "hub.topic": f"https://www.youtube.com/xml/feeds/videos.xml?channel_id={channel_id}",
            "hub.callback": f"{PUBLIC_URL}/youtube",
            "hub.secret": YOUTUBE_WEBHOOK_SECRET,
        }
        if mode == "subscribe":
            data["hub.lease_seconds"] = 432000
        try:
            async with self.session.post(
                "https://pubsubhubbub.appspot.com/subscribe", data=data
            ) as resp:
                if resp.status >= 400:
                    return False, f"HTTP {resp.status}"
                return True, ""
        except Exception as e:
            return False, str(e)

    async def internal_takeover_handler(self, request):
        signature = request.headers.get("X-Signature")
        timestamp = request.headers.get("X-Timestamp")

        if not signature or not timestamp:
            return web.Response(status=401, text="Missing authentication headers")

        # 1. Validate Timestamp to prevent replay attacks (must be within 60 seconds)
        try:
            ts = float(timestamp)
            now = datetime.datetime.now(datetime.timezone.utc).timestamp()
            # float("nan") makes the window check false and would be replayable
            # forever if it were ever signed. Reject every non-finite value.
            if not math.isfinite(ts) or abs(now - ts) > 60:
                logger.warning(
                    f"⚠️ Takeover attempt rejected: Expired timestamp ({timestamp})"
                )
                return web.Response(status=401, text="Expired timestamp")
        except ValueError:
            return web.Response(status=400, text="Invalid timestamp format")

        # 2. Cryptographic HMAC-SHA256 Verification
        message = timestamp.encode("utf-8")
        secret = INTERNAL_API_SECRET.encode("utf-8")
        expected_mac = hmac.new(secret, message, hashlib.sha256).hexdigest()

        if not hmac.compare_digest(expected_mac, signature):
            logger.warning(
                f"⚠️ Unauthorized takeover attempt! Invalid signature from {request.remote}"
            )
            return web.Response(status=403, text="Invalid signature")

        # 3. Success! Yield the server
        logger.info(
            "🛑 Authorized takeover signal received via API! Yielding gracefully..."
        )

        # Schedule the shutdown so we can return the 200 OK response to Ansible immediately
        asyncio.create_task(self.delayed_shutdown())

        return web.Response(status=200, text="Takeover accepted. Shutting down.")

    async def delayed_shutdown(self):
        # Wait 1 second to ensure the HTTP 200 OK is sent back to the client
        await asyncio.sleep(1)

        # Saves state to DynamoDB and closes Discord
        await discord_bot.close()

        # Exit with code 0 so systemd's 'Restart=on-failure' leaves this dead process in the grave
        _exit(0)

    async def youtube_webhook_handler(self, request):
        if request.method == "GET":
            # The hub is waiting on this response. Streamers are loaded in
            # event_ready, after the server is already accepting GETs. A 404
            # here is a rejected subscription, so wait for that load.
            await self._startup_ready.wait()
            mode = request.query.get("hub.mode", "")
            topic = request.query.get("hub.topic", "")
            challenge = request.query.get("hub.challenge") or ""
            accepted = youtube_verification_challenge(
                mode, topic, challenge, YOUTUBE_STREAMERS
            )
            if accepted:
                return web.Response(text=accepted)
            if mode or topic or challenge:
                logger.warning(
                    "Rejected YouTube WebSub verification mode=%s topic=%s from %s",
                    mode,
                    topic,
                    request.remote,
                )
            return web.Response(status=404)

        # 1. Read the raw body bytes for signature verification
        body = await request.read()

        # 2. Verify Google's Signature (YouTube uses SHA1)
        signature = request.headers.get("X-Hub-Signature")
        if not signature:
            logger.warning("⚠️ YouTube Webhook missing signature! (Spoof attempt?)")
            return web.Response(status=403, text="Forbidden")

        secret = YOUTUBE_WEBHOOK_SECRET.encode("utf-8")
        expected_mac = "sha1=" + hmac.new(secret, body, hashlib.sha1).hexdigest()

        if not hmac.compare_digest(expected_mac, signature):
            logger.warning(
                f"⚠️ YouTube Webhook signature mismatch! Unauthorized access attempt from {request.remote}"
            )
            return web.Response(status=403, text="Invalid signature")

        # 3. Parse the verified XML
        try:
            xml_text = body.decode("utf-8")
            root = ET.fromstring(xml_text)
            ns = {
                "atom": "http://www.w3.org/2005/Atom",
                "yt": "http://purl.org/yt/2012",
            }
            entry = root.find("atom:entry", ns)
            if entry is not None:
                vid_elem = entry.find("yt:videoId", ns)
                cid_elem = entry.find("yt:channelId", ns)
                if vid_elem is not None and cid_elem is not None:
                    video_id = vid_elem.text
                    channel_id = cid_elem.text
                    # Streamers are loaded in event_ready, after the server is
                    # already accepting posts. Queue the video until then.
                    if video_id and await self._defer_startup(
                        "youtube", (video_id, channel_id)
                    ):
                        pass
                    elif video_id and channel_id in YOUTUBE_STREAMERS:
                        asyncio.create_task(self.initial_youtube_check(video_id))
        except Exception as e:
            logger.error(f"YouTube XML Parse Error: {e}")

        return web.Response(text="OK")

    async def run_youtube_backfill(self):
        logger.info(f"🔎 Backfilling YouTube State (limit {YOUTUBE_BACKFILL_CHECK})...")
        if not YOUTUBE_API_KEY:
            logger.warning("   ⚠️ No API Key found. Skipping Backfill.")
            return

        tasks = []
        rss_headers = {
            "User-Agent": "Mozilla/5.0 (compatible; DiscordTwitchBot/2.0; +http://discordapp.com)"
        }

        for channel_id in list(YOUTUBE_STREAMERS):
            playlist_id = None
            try:
                url = "https://www.googleapis.com/youtube/v3/channels"
                params = {
                    "part": "contentDetails",
                    "id": channel_id,
                    "key": YOUTUBE_API_KEY,
                }
                async with self.session.get(url, params=params) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        if data.get("items"):
                            playlist_id = data["items"][0]["contentDetails"][
                                "relatedPlaylists"
                            ]["uploads"]
                    elif resp.status == 403:
                        err = await resp.json()
                        reason = err.get("error", {}).get("message", "Unknown 403")
                        logger.warning(
                            f"   ⚠️ API Lookup 403 for {channel_id}: {reason}"
                        )
            except Exception as e:
                logger.debug(f"   ⚠️ API Lookup exc for {channel_id}: {e}")

            if not playlist_id and channel_id.startswith("UC"):
                playlist_id = "UU" + channel_id[2:]

            success = False
            if playlist_id:
                try:
                    url = "https://www.googleapis.com/youtube/v3/playlistItems"
                    params = {
                        "part": "contentDetails",
                        "playlistId": playlist_id,
                        "maxResults": YOUTUBE_BACKFILL_CHECK,
                        "key": YOUTUBE_API_KEY,
                    }
                    async with self.session.get(url, params=params) as resp:
                        if resp.status == 200:
                            data = await resp.json()
                            for item in data.get("items", []):
                                vid = item["contentDetails"]["videoId"]
                                tasks.append(
                                    self.initial_youtube_check(vid, save=False)
                                )
                            success = True
                        elif resp.status == 403:
                            err = await resp.json()
                            reason = err.get("error", {}).get("message", "Unknown 403")
                            logger.warning(
                                f"   ⚠️ Playlist Fetch 403 for {channel_id}: {reason}"
                            )
                except Exception as e:
                    logger.debug(f"   ⚠️ Playlist Fetch exc: {e}")

            if not success:
                try:
                    url = f"https://www.youtube.com/feeds/videos.xml?channel_id={channel_id}"
                    async with self.session.get(url, headers=rss_headers) as resp:
                        if resp.status == 200:
                            xml_text = await resp.text()
                            root = ET.fromstring(xml_text)
                            ns = {
                                "atom": "http://www.w3.org/2005/Atom",
                                "yt": "http://purl.org/yt/2012",
                            }
                            for entry in root.findall("atom:entry", ns)[
                                :YOUTUBE_BACKFILL_CHECK
                            ]:
                                vid_elem = entry.find("yt:videoId", ns)
                                if vid_elem is not None and vid_elem.text:
                                    tasks.append(
                                        self.initial_youtube_check(
                                            vid_elem.text, save=False
                                        )
                                    )
                        else:
                            logger.warning(
                                f"   ❌ RSS Fallback failed for {channel_id}: {resp.status}"
                            )
                except Exception as e:
                    logger.warning(f"   ❌ RSS Fallback exc for {channel_id}: {e}")

        if tasks:
            await self._gather_youtube_backfill(tasks)
            await sync_state_to_dynamodb()

    async def _gather_youtube_backfill(self, tasks) -> None:
        limit = asyncio.Semaphore(_YOUTUBE_BACKFILL_CONCURRENCY)

        async def limited(check):
            async with limit:
                await check

        await asyncio.gather(*(limited(task) for task in tasks))

    async def initial_youtube_check(self, video_id, save=True):
        try:
            data = await self.fetch_youtube_data(video_id)
        except Exception as e:
            logger.error(f"API Error fetching {video_id}: {e}")
            # WebSub often arrives before videos.list will serve the id, and a
            # transient error used to drop the video with no retry.
            await self._retry_youtube_later(video_id, save)
            return
        if not data:
            if not YOUTUBE_API_KEY:
                await self.remove_youtube_job(video_id, save)
                return
            logger.info(f"   ⏳ {video_id} is not visible in the API yet. Retrying.")
            await self._retry_youtube_later(video_id, save)
            return

        snippet = data["snippet"]
        channel_id = snippet.get("channelId")
        if channel_id not in YOUTUBE_STREAMERS:
            logger.info(
                f"   ℹ️ Skipping {video_id}: channel {channel_id} is no longer tracked."
            )
            await self.remove_youtube_job(video_id, save)
            return

        live_details = data.get("liveStreamingDetails", {})
        is_live = snippet.get("liveBroadcastContent") == "live"
        scheduled_start = live_details.get("scheduledStartTime")
        actual_end = live_details.get("actualEndTime")

        # 1. If YouTube confirms it has an actual end time, it's definitively over. Drop it!
        if actual_end:
            await self.remove_youtube_job(video_id, save)
            return

        if is_live:
            if await self.send_youtube_notification(data):
                await self.remove_youtube_job(video_id, save)
            else:
                await self._retry_youtube_later(video_id, save)
        elif scheduled_start:
            dt = datetime.datetime.fromisoformat(scheduled_start.replace("Z", "+00:00"))
            now = datetime.datetime.now(datetime.timezone.utc)

            # 2. Ignore placeholder "waiting rooms" scheduled more than 45 days out
            if dt > now + datetime.timedelta(days=45):
                logger.info(
                    f"   ⏭️ Skipping {video_id}: Scheduled > 45 days in the future."
                )
                await self.remove_youtube_job(video_id, save)
                return

            # 3. Ignore stale schedules that missed their time by > 2 days and never went live
            if dt < now - datetime.timedelta(days=2):
                logger.info(
                    f"   ⏭️ Skipping {video_id}: Scheduled > 2 days in the past."
                )
                await self.remove_youtube_job(video_id, save)
                return

            logger.info(f"   🗓️ Scheduled for {dt}. Queueing Sniper.")
            run_time = dt - datetime.timedelta(minutes=3)
            if run_time < now:
                run_time = now + datetime.timedelta(seconds=10)
            self.schedule_youtube_sniper(video_id, dt, run_time)
            if save:
                await sync_state_to_dynamodb()

    def _youtube_retry_expired(self, scheduled_time, now) -> bool:
        return now >= scheduled_time + datetime.timedelta(minutes=21)

    async def _retry_youtube_later(self, video_id, save, scheduled_time=None):
        now = datetime.datetime.now(datetime.timezone.utc)
        when = scheduled_time or now
        if scheduled_time is not None and self._youtube_retry_expired(when, now):
            logger.info(f"   🛑 Giving up on {video_id} after repeated failures.")
            # Release before the sync so the sniper row is actually removed.
            _release_youtube_check(video_id)
            await sync_state_to_dynamodb()
            return
        self.schedule_youtube_sniper(
            video_id, when, now + datetime.timedelta(seconds=90)
        )
        if save:
            _release_youtube_check(video_id)
            await sync_state_to_dynamodb()

    async def check_youtube_status(self, video_id, scheduled_time):
        # Hold the row before the first await. APScheduler has already removed
        # this date job, so pending_ids is the only thing keeping it.
        # _hold_submitted_sniper adds the same id before this coroutine starts.
        _youtube_checks_in_flight.add(f"yt_{video_id}")
        try:
            now = datetime.datetime.now(datetime.timezone.utc)
            try:
                data = await self.fetch_youtube_data(video_id)
            except Exception as e:
                logger.error(f"API Error sniper {video_id}: {e}")
                # The date job has already been consumed. Give up once the old
                # window has passed so a dead video cannot poll forever.
                await self._retry_youtube_later(
                    video_id, save=False, scheduled_time=scheduled_time
                )
                return
            if not data:
                if self._youtube_retry_expired(scheduled_time, now):
                    logger.info(f"   🛑 Giving up on {video_id} (video not found).")
                    _release_youtube_check(video_id)
                    await sync_state_to_dynamodb()
                    return
                logger.info(f"   ⏳ {video_id} is not in the API yet. Retrying.")
                self.schedule_youtube_sniper(
                    video_id, scheduled_time, now + datetime.timedelta(seconds=90)
                )
                return

            channel_id = data["snippet"].get("channelId")
            if channel_id not in YOUTUBE_STREAMERS:
                logger.info(
                    f"   🛑 Giving up on {video_id}: channel {channel_id} is no longer tracked."
                )
                _release_youtube_check(video_id)
                await sync_state_to_dynamodb()
                return

            is_live = data["snippet"].get("liveBroadcastContent") == "live"

            if is_live:
                logger.info(f"🎯 Sniper Hit! {video_id} is LIVE.")
                if not await self.send_youtube_notification(data):
                    await self._retry_youtube_later(
                        video_id, save=False, scheduled_time=scheduled_time
                    )
                    return
                # send_youtube_notification synced while this id was in flight,
                # which keeps the sniper row. Drop it now that the monitor owns it.
                _release_youtube_check(video_id)
                await sync_state_to_dynamodb()
                return

            # A retry scheduled before videos.list knew the premiere used "now"
            # as the start. Follow the real start instead of giving up 21 minutes
            # later, or the stream never gets a sniper.
            if await self._adopt_youtube_schedule(video_id, scheduled_time, data):
                return

            if now < (scheduled_time + datetime.timedelta(minutes=3)):
                self.schedule_youtube_sniper(
                    video_id, scheduled_time, now + datetime.timedelta(seconds=90)
                )
            elif now < (scheduled_time + datetime.timedelta(minutes=21)):
                self.schedule_youtube_sniper(
                    video_id, scheduled_time, now + datetime.timedelta(minutes=3)
                )
            else:
                logger.info(f"   🛑 Giving up on {video_id} (Never went live).")
                _release_youtube_check(video_id)
                await sync_state_to_dynamodb()
        finally:
            _youtube_checks_in_flight.discard(f"yt_{video_id}")

    async def _adopt_youtube_schedule(self, video_id, scheduled_time, data) -> bool:
        """Requeue the sniper when YouTube's start time disagrees with the job.

        True means this attempt is finished (requeued or dropped).
        """
        live_details = data.get("liveStreamingDetails") or {}
        if live_details.get("actualEndTime"):
            logger.info(f"   🛑 Giving up on {video_id}: broadcast already ended.")
            _release_youtube_check(video_id)
            await sync_state_to_dynamodb()
            return True
        scheduled_start = live_details.get("scheduledStartTime")
        if not scheduled_start:
            return False
        dt = datetime.datetime.fromisoformat(scheduled_start.replace("Z", "+00:00"))
        if abs(dt - scheduled_time) <= datetime.timedelta(minutes=1):
            return False
        now = datetime.datetime.now(datetime.timezone.utc)
        if dt > now + datetime.timedelta(days=45) or dt < now - datetime.timedelta(
            days=2
        ):
            logger.info(
                f"   🛑 Giving up on {video_id}: schedule {dt} is outside the tracking window."
            )
            _release_youtube_check(video_id)
            await sync_state_to_dynamodb()
            return True
        run_time = dt - datetime.timedelta(minutes=3)
        if run_time < now:
            run_time = now + datetime.timedelta(seconds=10)
        logger.info(f"   🗓️ {video_id} is scheduled for {dt}. Queueing sniper.")
        self.schedule_youtube_sniper(video_id, dt, run_time)
        _release_youtube_check(video_id)
        await sync_state_to_dynamodb()
        return True

    async def check_youtube_offline(self, video_id):
        if video_id not in youtube_active_messages:
            self.remove_youtube_monitor(video_id)
            return
        try:
            data = await self.fetch_youtube_data(video_id)
        except Exception as e:
            logger.error(f"API Error checking offline status for {video_id}: {e}")
            return  # Abort check, keep assuming it's live!

        if youtube_broadcast_ended(data) is not True:
            return

        msg = await self._resolve_stored_message(youtube_active_messages, video_id)
        if isinstance(msg, int):
            # Discord could not be read. Try again on the next interval.
            return
        try:
            if msg is not None:
                old_embed = msg.embeds[0] if msg.embeds else None
                new_embed = discord.Embed(
                    title=old_embed.title if old_embed is not None else "Stream ended",
                    url=old_embed.url if old_embed is not None else None,
                    description="**Stream Ended**",
                    color=0x2C2F33,
                    timestamp=datetime.datetime.now(datetime.timezone.utc),
                )
                if old_embed is not None and old_embed.image:
                    new_embed.set_image(url=old_embed.image.url)
                await msg.edit(content=None, embed=new_embed)
        except discord.NotFound:
            pass
        except discord.HTTPException as e:
            logger.error(f"Failed to edit offline message for {video_id}: {e}")
            return
        except Exception as e:
            logger.error(f"Failed to edit offline message for {video_id}: {e}")
            return  # keep tracking until a later check can edit the message

        if video_id in youtube_active_messages:
            del youtube_active_messages[video_id]
        self.remove_youtube_monitor(video_id)
        await sync_state_to_dynamodb()

    def remove_youtube_monitor(self, video_id):
        job_id = f"yt_monitor_{video_id}"
        if scheduler.get_job(job_id):
            scheduler.remove_job(job_id)

    async def fetch_youtube_data(self, video_id):
        if not YOUTUBE_API_KEY:
            return None
        if not self.session:
            return None
        url = "https://www.googleapis.com/youtube/v3/videos"
        params = {
            "part": "snippet,liveStreamingDetails,statistics",
            "id": video_id,
            "key": YOUTUBE_API_KEY,
        }
        async with self.session.get(url, params=params) as resp:
            if resp.status != 200:
                raise Exception(f"YouTube API Error {resp.status}")
            js = await resp.json()
            return js["items"][0] if js["items"] else None

    def _set_twitch_stream_id(self, s_id: str, stream_id) -> bool:
        """Record a Helix stream id. True when the caller should persist it.

        Caller must hold _twitch_lock for s_id. An in-flight placeholder is
        left alone. A bare message id is remembered in memory only, because
        sync would keep the existing row untouched.
        """
        new_id = str(stream_id or "")
        if not new_id:
            return False
        msg = twitch_active_messages.get(s_id)
        if msg is None or msg == 0:
            return False
        changed = twitch_active_stream_ids.get(s_id) != new_id
        if changed:
            twitch_active_stream_ids[s_id] = new_id
        if isinstance(msg, int):
            return False
        return changed

    def _twitch_ended_embed(self, s_login: str) -> discord.Embed:
        ts = int(datetime.datetime.now().timestamp())
        return discord.Embed(
            title=f"⚫ {s_login} ended.",
            description=f"Ended at <t:{ts}:T>.",
            color=0x2C2F33,
        )

    def _schedule_twitch_check(
        self, s_id: str, s_login: str, delay: int = 3600
    ) -> None:
        existing = twitch_active_tasks.get(s_id)
        current = asyncio.current_task()
        if existing is not None and existing is not current and not existing.done():
            existing.cancel()
        twitch_active_tasks[s_id] = asyncio.create_task(
            self.delayed_check(s_id, s_login, delay=delay)
        )

    async def _resolve_stored_message(self, store: dict, key):
        """Return the Discord message, None if it was deleted, or the int id if fetch failed."""
        msg = store.get(key)
        if msg is None or msg == 0 or not isinstance(msg, int):
            return msg
        channel = await discord_channel()
        if channel is None:
            return msg
        try:
            fetched = await channel.fetch_message(msg)
        except discord.NotFound:
            return None
        except Exception as e:
            logger.error(f"Failed to fetch Discord message {msg}: {e}")
            return msg
        store[key] = fetched
        return fetched

    async def force_stream_offline(
        self, s_id: str, s_login: str, *, drop_on_failure: bool = False
    ) -> bool:
        """Clear a live Twitch alert. False leaves it tracked so a later pass can retry."""
        msg = await self._resolve_stored_message(twitch_active_messages, s_id)
        if msg == 0 or isinstance(msg, int):
            if not drop_on_failure:
                self._schedule_twitch_check(s_id, s_login, delay=60)
                return False
        elif msg is not None:
            try:
                await msg.edit(content=None, embed=self._twitch_ended_embed(s_login))
            except discord.NotFound:
                pass
            except Exception as e:
                logger.error(f"Could not edit offline message for {s_login}: {e}")
                if not drop_on_failure:
                    self._schedule_twitch_check(s_id, s_login, delay=60)
                    return False
        twitch_active_messages.pop(s_id, None)
        twitch_active_stream_ids.pop(s_id, None)

        # delayed_check calls this and then syncs. Cancelling the current task
        # would drop that sync on the floor.
        task = twitch_active_tasks.pop(s_id, None)
        if task is not None and task is not asyncio.current_task():
            task.cancel()
        return True

    async def send_youtube_notification(self, data) -> bool:
        """Post a YouTube alert. True means the video is tracked (or was skipped on purpose)."""
        vid_id = data["id"]
        channel_id = data["snippet"]["channelId"]
        if channel_id not in YOUTUBE_STREAMERS:
            logger.info(
                f"   ℹ️ Skipping {vid_id}: channel {channel_id} is no longer tracked."
            )
            return True

        existing = youtube_active_messages.get(vid_id, None)
        if existing:
            logger.info(f"   ℹ️ Skipping duplicate notification for {vid_id}")
            return True
        if vid_id in youtube_active_messages:
            # Placeholder 0: another send is in flight. Let the caller retry
            # in case that send fails and clears the placeholder.
            return False
        youtube_active_messages[vid_id] = 0
        try:
            channel_name = YOUTUBE_STREAMERS.get(
                channel_id, data["snippet"]["channelTitle"]
            )
            url = f"https://www.youtube.com/watch?v={vid_id}"

            title_prefix = "🔴"
            desc = f"**{channel_name}** is LIVE on YouTube!"
            color = 0xFF0000

            embed = discord.Embed(
                title=f"{title_prefix} {data['snippet']['title']}",
                url=url,
                description=desc,
                color=color,
                timestamp=datetime.datetime.now(datetime.timezone.utc),
            )
            thumbs = data["snippet"].get("thumbnails") or {}
            thumb = thumbs.get("maxres") or thumbs.get("high") or thumbs.get("default")
            if thumb and thumb.get("url"):
                embed.set_image(url=thumb["url"])

            chan = await discord_channel()
            if not chan:
                youtube_active_messages.pop(vid_id, None)
                logger.error(
                    "Failed to send youtube message: Discord channel unavailable"
                )
                return False
            msg = await chan.send(
                content=f"{title_prefix} **{channel_name}** is LIVE! {url}",
                embed=embed,
            )
        except Exception as e:
            # If Discord fails to send, delete the eager lock so a later check can try again.
            youtube_active_messages.pop(vid_id, None)
            logger.error(f"Failed to send youtube message to Discord: {e}")
            return False

        youtube_active_messages[vid_id] = msg
        try:
            self.schedule_youtube_monitor(vid_id, immediate=False)
        except Exception as e:
            logger.error(
                f"YouTube alert for {vid_id} was sent, but the monitor was not scheduled: {e}"
            )
        await sync_state_to_dynamodb()
        return True

    async def remove_youtube_job(self, video_id, save=True):
        job_id = f"yt_{video_id}"
        if scheduler.get_job(job_id):
            scheduler.remove_job(job_id)
            if save:
                await sync_state_to_dynamodb()

    async def _ensure_youtube_sub(self, channel_id: str, label: str, mode: str) -> bool:
        for attempt in range(4):
            ok, err = await self._youtube_hub(mode, channel_id)
            if ok:
                if mode == "subscribe":
                    logger.info(f"   ➜ Subscribed to YouTube: {label} ({channel_id})")
                else:
                    logger.info(f"   ➜ Sent Unsub request for YouTube: {label}")
                return True
            logger.error(
                f"   ❌ Failed YouTube {mode} for {label} ({err}) - Attempt {attempt + 1}/4"
            )
            if attempt < 3:
                await asyncio.sleep(15)
        return False

    async def _wait_youtube_maint(self, seconds: float) -> None:
        try:
            await asyncio.wait_for(self._youtube_wake.wait(), timeout=seconds)
        except asyncio.TimeoutError:
            return
        self._youtube_wake.clear()

    async def maintain_youtube_subs(self):
        await discord_bot.wait_until_ready()
        while not discord_bot.is_closed():
            any_failed = False
            try:
                logger.info("📡 Renewing YouTube WebSub Leases...")
                for cid, name in list(YOUTUBE_STREAMERS.items()):
                    if not await self._ensure_youtube_sub(cid, name, "subscribe"):
                        any_failed = True
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("YouTube subscription maintenance failed")
                any_failed = True
            # A failed lease should be retried within the hour, not in four days.
            # reconcile_streamers sets the wake event when a new subscribe fails
            # so this sleep does not hide that channel until the next renewal.
            await self._wait_youtube_maint(3600 if any_failed else 345600)

    # Twitch Logic
    async def _subscribe_twitch(self, s_id: str, s_name: str) -> bool:
        for attempt in range(4):
            try:
                await self.subscribe_webhook(
                    payload=StreamOnlineSubscription(
                        broadcaster_user_id=s_id, version="1"
                    ),
                    callback_url=PUBLIC_URL,
                )
                await self.subscribe_webhook(
                    payload=StreamOfflineSubscription(
                        broadcaster_user_id=s_id, version="1"
                    ),
                    callback_url=PUBLIC_URL,
                )
                self._twitch_sub_failed.discard(s_id)
                logger.info(f"   ➜ Subscribed to Twitch: {s_name}")
                return True
            except ValueError as e:
                # A bad secret or callback will not start working on the next poll.
                logger.error(f"   ❌ Failed Twitch {s_name}: {e}")
                self._twitch_sub_failed.discard(s_id)
                return False
            except Exception as e:
                logger.error(
                    f"   ❌ Failed Twitch {s_name}: {e} - Attempt {attempt + 1}/4"
                )
                if attempt < 3:
                    await asyncio.sleep(5 * (attempt + 1))
        self._twitch_sub_failed.add(s_id)
        return False

    async def _run_twitch_subscribe_sweep(self, subscribe, user_ids=None) -> None:
        """Subscribe, then ask Helix who is live. Offlines in that gap stay down.

        Startup already does this around EventSub setup. A roster change and a
        failed-subscription retry do the same subscribe-then-sweep, and a
        stream.offline during those calls was announced again while Helix
        still listed it.
        """
        own_guard = not self._record_startup_offlines
        if own_guard:
            self._record_startup_offlines = True
        try:
            await subscribe()
            await self.announce_current_twitch_streams(user_ids)
        finally:
            if own_guard:
                self._record_startup_offlines = False
                self._startup_offline_ids.clear()
                self._startup_blocked_onlines.clear()
                self._startup_live_online_ids.clear()
                self._startup_deferred_online_order.clear()

    async def _retry_failed_twitch_subs(self) -> None:
        recovered = []

        async def subscribe() -> None:
            for s_id in list(self._twitch_sub_failed):
                if s_id not in TWITCH_STREAMERS:
                    self._twitch_sub_failed.discard(s_id)
                    continue
                if await self._subscribe_twitch(s_id, TWITCH_STREAMERS[s_id]):
                    # stream.online already fired while we were unsubscribed.
                    recovered.append(s_id)

        await self._run_twitch_subscribe_sweep(subscribe, recovered)

    async def _drop_our_eventsubs(self, *, only_untracked: bool) -> None:
        """Delete EventSub subscriptions that call this process's public URL.

        only_untracked leaves subscriptions for broadcasters we still follow.
        A generated EventSub secret has to replace every subscription on this
        callback, because the previous HMAC no longer matches. Subscriptions
        that point somewhere else stay. They may belong to another app on the
        same Twitch client id.
        """
        if not PUBLIC_URL:
            return
        wanted = PUBLIC_URL.rstrip("/")
        events = await self.fetch_eventsub_subscriptions()
        async for sub in events.subscriptions:
            callback = getattr(getattr(sub, "transport", None), "callback", None)
            if not callback or callback.rstrip("/") != wanted:
                continue
            condition = getattr(sub, "condition", None) or {}
            broadcaster = str(condition.get("broadcaster_user_id", ""))
            if only_untracked and broadcaster in TWITCH_STREAMERS:
                continue
            await sub.delete()
            logger.info(
                f"   Removed EventSub {sub.id} for broadcaster {broadcaster or '?'}"
            )

    async def setup_twitch_subs(self):
        try:
            await self._drop_our_eventsubs(
                only_untracked=not TWITCH_EVENTSUB_SECRET_GENERATED
            )
        except Exception as e:
            logger.error(f"Failed to drop EventSub subscriptions: {e}")
        logger.info(f"📋 Subscribing {len(TWITCH_STREAMERS)} Twitch channels...")
        for s_id, s_name in list(TWITCH_STREAMERS.items()):
            await self._subscribe_twitch(s_id, s_name)

    async def event_stream_offline(
        self, payload: twitchio.StreamOffline, *, from_replay: bool = False
    ) -> None:
        # from_replay marks a startup-queue event. Queued and live offlines
        # share the numeric order below. The flag used to skip that order.
        if await self._defer_startup("offline", payload):
            return
        s_id = str(payload.broadcaster.id)
        s_login = payload.broadcaster.name or TWITCH_STREAMERS.get(s_id, s_id)
        stream_id = str(getattr(payload, "id", "") or "")
        async with _twitch_lock(s_id):
            current = str(twitch_active_stream_ids.get(s_id, "") or "")
            # stream.offline carries the stream id (Twitch added it in 2026).
            # A delayed offline for an older broadcast must not retire the one
            # that replaced it. A greater id is a later broadcast: once that
            # one ends, the id still in memory has ended too.
            if (
                current
                and stream_id
                and current != stream_id
                and _broadcast_is_newer(stream_id, current) is not True
            ):
                # Memory can still hold one broadcast while another online
                # sits in the startup queue. This offline ends that queued
                # id when it is not a later broadcast than the offline.
                self._remember_deferred_offline(s_id, stream_id)
                # Helix can still list this older id after the newer alert
                # is gone. Record it so the subscribe sweep does not post it.
                if stream_id and self._record_startup_offlines:
                    self._startup_offline_ids.add((s_id, stream_id))
                logger.info(
                    f"   ℹ️ Ignoring offline for {s_login} stream {stream_id}; current is {current}"
                )
                return
            ended_older = (
                current if current and stream_id and current != stream_id else ""
            )
            if await self.force_stream_offline(s_id, s_login):
                # Remember every offline in this subscribe gap. Helix can
                # still list that id, or an older one, for a few seconds.
                # A channel with no alert in memory is the usual restart
                # case: the stream went live while this process was down,
                # then ended before the sweep. A newer Helix id is a later
                # broadcast and stays eligible.
                if stream_id and self._record_startup_offlines:
                    self._startup_offline_ids.add((s_id, stream_id))
                    # Helix may still list the broadcast this newer offline
                    # replaced. The sweep must not post that id either.
                    if ended_older:
                        self._startup_offline_ids.add((s_id, ended_older))
                    # A greater numeric id is a later broadcast, even when its
                    # online is later in this queue. Non-decimal ids keep
                    # arrival order, so a later held online stays eligible.
                    self._remember_deferred_offline(s_id, stream_id)
                    self._startup_blocked_onlines.add((s_id, stream_id))
                await sync_state_to_dynamodb()

    def _helix_ended_during_subscribe(self, s_id: str, stream_id: str) -> bool:
        """True when Helix is listing a broadcast that already went offline.

        The exact id is ended. A decimal id that is not newer than a recorded
        offline is an earlier broadcast, so Helix lag must not revive it.
        Ids that are not decimal only match exactly.
        """
        sid = str(stream_id or "")
        if not sid:
            return False
        for recorded_sid, recorded_id in self._startup_offline_ids:
            if recorded_sid != s_id:
                continue
            if recorded_id == sid:
                return True
            if _broadcast_is_newer(sid, recorded_id) is False:
                return True
        return False

    def _offline_ends_held_online(self, s_id: str, stream_id: str) -> bool:
        """True when this offline ends a stream.online still waiting to replay."""
        if not stream_id:
            return False
        for queued in self._startup_deferred_online_order:
            if queued[0] != s_id:
                continue
            if queued[1] == stream_id:
                return True
            if _broadcast_is_newer(queued[1], stream_id) is False:
                return True
        return False

    def _remember_deferred_offline(self, s_id: str, stream_id: str) -> None:
        """An offline ends that held online and every held online that is not newer.

        A greater numeric stream id is a later broadcast, even when it was
        queued after this offline. Ids that are not decimal fall back to
        arrival order: a later held online stays eligible, and an earlier one
        already ended when this broadcast started.
        """
        if not stream_id or not self._record_startup_offlines:
            return
        key = (s_id, stream_id)
        # The online for this id may never have been held. A live offline
        # during subscribe, or a queued offline whose online was missed,
        # still ends every held broadcast that is not a later id.
        if self._offline_ends_held_online(s_id, stream_id):
            self._startup_offline_ids.add(key)
            self._startup_blocked_onlines.add(key)
        try:
            last = self._startup_deferred_online_order.index(key)
        except ValueError:
            last = None
        for index, queued in enumerate(self._startup_deferred_online_order):
            if queued[0] != s_id:
                continue
            newer = _broadcast_is_newer(queued[1], stream_id)
            if newer is True:
                continue
            if newer is None:
                # Non-decimal ids keep arrival order. A live offline whose
                # own online was never held must not drop a different held
                # id: that pair cannot be ordered. A later queued online
                # stays eligible when this offline's online was held.
                if last is None:
                    if queued != key:
                        continue
                elif index > last:
                    continue
            self._startup_offline_ids.add(queued)
            self._startup_blocked_onlines.add(queued)

    def _note_live_online(self, s_id: str, stream_id: str) -> bool:
        """Remember a live online that arrived during subscribe.

        True means this id is older than a held broadcast and must not be
        announced. A greater numeric stream id is the later broadcast. Ids
        that are not decimal keep arrival order, where the live event wins.
        """
        if not self._record_startup_offlines:
            return False
        live_id = str(stream_id or "")
        if not live_id:
            return False
        held_is_newer = False
        same = None
        for key in self._startup_deferred_online_ids:
            if key[0] != s_id:
                continue
            if key[1] == live_id:
                same = key
                continue
            if _broadcast_is_newer(key[1], live_id) is True:
                held_is_newer = True
                continue
            self._startup_blocked_onlines.add(key)
            self._startup_offline_ids.add(key)
        if held_is_newer:
            # This live event is an earlier broadcast. Block a queued copy
            # of it too, or replay would retire the newer one. The sweep
            # must not point the alert at this older id afterwards.
            self._startup_offline_ids.add((s_id, live_id))
            if same is not None:
                self._startup_blocked_onlines.add(same)
                self._startup_offline_ids.add(same)
            return True
        self._startup_live_online_ids.add((s_id, live_id))
        return False

    async def _drop_alert_replaced_by_ended_online(
        self, s_id: str, skipped_stream_id: str
    ) -> None:
        """Retire an alert the skipped online would have replaced.

        The skipped broadcast ended during subscribe. A restored alert for
        the previous broadcast would otherwise stay LIVE, because replay is
        what used to mark it ended. An alert posted by a newer live online
        stays up.
        """
        async with _twitch_lock(s_id):
            active = str(twitch_active_stream_ids.get(s_id, "") or "")
            if (s_id, active) in self._startup_live_online_ids:
                return
            if (
                active
                and (s_id, active) in self._startup_deferred_online_ids
                and (s_id, active) not in self._startup_blocked_onlines
            ):
                return
            if _broadcast_is_newer(active, skipped_stream_id) is True:
                # Restored state can already be a later broadcast than the
                # held online we are skipping. Ending the older one must
                # not take the live alert down.
                return
            if s_id not in twitch_active_messages and not active:
                return
            logger.info(
                "   ℹ️ Retiring %s alert for %s; deferred stream %s ended during startup",
                s_id,
                active or "?",
                skipped_stream_id,
            )
            login = TWITCH_STREAMERS.get(s_id, s_id)
            if await self.force_stream_offline(s_id, login):
                await sync_state_to_dynamodb()

    async def event_stream_online(
        self, payload: twitchio.StreamOnline, *, from_replay: bool = False
    ) -> None:
        s_id = str(payload.broadcaster.id)
        s_login = payload.broadcaster.name or TWITCH_STREAMERS.get(s_id, s_id)
        # Premieres, reruns, playlists, and watch parties are not a live broadcast.
        if payload.type != "live":
            logger.info(f"   ℹ️ Ignoring {payload.type} event for {s_login}")
            return
        if await self._defer_startup("online", payload):
            return
        if not from_replay and self._note_live_online(
            s_id, str(getattr(payload, "id", "") or "")
        ):
            logger.info(
                "   ℹ️ Ignoring online for %s stream %s; a newer broadcast is still held",
                s_login,
                getattr(payload, "id", ""),
            )
            return
        await self._handle_twitch_online(s_id, s_login, payload.id)

    async def announce_current_twitch_streams(self, user_ids=None):
        if user_ids is None:
            ids = list(TWITCH_STREAMERS.keys())
        else:
            ids = [s_id for s_id in user_ids if s_id in TWITCH_STREAMERS]
        if not ids:
            return
        logger.info(
            f"🔎 Checking {len(ids)} Twitch channels for streams already live..."
        )
        for start in range(0, len(ids), 100):
            chunk = ids[start : start + 100]
            try:
                async for stream in self.fetch_streams(user_ids=chunk, first=100):
                    if not _helix_stream_is_live(stream):
                        logger.info(
                            f"   ℹ️ Skipping Twitch stream {stream.id} ({stream.type})"
                        )
                        continue
                    s_id = str(stream.user.id)
                    if s_id not in TWITCH_STREAMERS:
                        continue
                    if s_id in twitch_active_messages:
                        if stream.id and self._helix_ended_during_subscribe(
                            s_id, str(stream.id)
                        ):
                            # Helix still lists a broadcast that ended during
                            # this subscribe. Do not point the live alert at it.
                            logger.info(
                                "   ℹ️ Not adopting %s stream %s; it went offline during subscribe",
                                s_id,
                                stream.id,
                            )
                            continue
                        current_id = str(twitch_active_stream_ids.get(s_id, "") or "")
                        if (
                            stream.id
                            and _broadcast_is_newer(current_id, str(stream.id)) is True
                        ):
                            # Helix can still list the previous broadcast for
                            # a few seconds. Do not rewind the id we already have.
                            logger.info(
                                "   ℹ️ Not adopting %s stream %s; current is %s",
                                s_id,
                                stream.id,
                                current_id,
                            )
                            continue
                        if stream.id:
                            async with _twitch_lock(s_id):
                                # stream.online and the hourly check hold this
                                # lock across Helix and Discord awaits. The id
                                # read above can be older than the one they
                                # store before this sweep gets the lock.
                                held = str(
                                    twitch_active_stream_ids.get(s_id, "") or ""
                                )
                                if _broadcast_is_newer(held, str(stream.id)) is True:
                                    logger.info(
                                        "   ℹ️ Not adopting %s stream %s; current is %s",
                                        s_id,
                                        stream.id,
                                        held,
                                    )
                                elif self._set_twitch_stream_id(s_id, stream.id):
                                    await sync_state_to_dynamodb()
                        continue
                    if self._helix_ended_during_subscribe(s_id, str(stream.id)):
                        logger.info(
                            "   ℹ️ Skipping %s stream %s; it went offline during subscribe",
                            s_id,
                            stream.id,
                        )
                        continue
                    s_login = stream.user.name or TWITCH_STREAMERS.get(s_id, s_id)
                    await self._handle_twitch_online(
                        s_id, s_login, stream.id, stream_data=stream
                    )
            except Exception as e:
                logger.error(f"Failed to sweep live Twitch streams: {e}")

    async def _handle_twitch_online(self, s_id, s_login, stream_id, stream_data=None):
        async with _twitch_lock(s_id):
            await self._announce_twitch(s_id, s_login, stream_id, stream_data)

    async def _announce_twitch(self, s_id, s_login, stream_id, stream_data=None):
        if stream_id is not None:
            stream_id = str(stream_id)

        if s_id in twitch_active_messages:
            old_stream_id = twitch_active_stream_ids.get(s_id)
            # If the stream IDs match perfectly, it's a true duplicate event
            if old_stream_id and stream_id and old_stream_id == stream_id:
                logger.info(f"   ℹ️ Ignoring duplicate online event for {s_login}")
                return
            if _broadcast_is_newer(str(old_stream_id or ""), str(stream_id or "")) is True:
                # A delayed stream.online for the previous broadcast must not
                # retire the one that replaced it. Non-decimal ids skip this.
                logger.info(
                    "   ℹ️ Ignoring online for %s stream %s; current is %s",
                    s_login,
                    stream_id,
                    old_stream_id,
                )
                return
            if twitch_active_messages.get(s_id) == 0 and not old_stream_id:
                # The lock makes this unreachable unless a previous attempt was
                # cancelled between setting the placeholder and clearing it.
                twitch_active_messages.pop(s_id, None)
                twitch_active_stream_ids.pop(s_id, None)
            else:
                logger.warning(
                    f"   ⚠️ Stale stream detected for {s_login} (Old: {old_stream_id}, New: {stream_id}). Retiring old message."
                )
                await self.force_stream_offline(s_id, s_login, drop_on_failure=True)

        # Hold the slot before any further await so a duplicate event cannot
        # announce the same stream twice.
        twitch_active_messages[s_id] = 0
        announced = False
        try:
            announced = await self._post_twitch_announcement(
                s_id, s_login, stream_id, stream_data
            )
        finally:
            if not announced and twitch_active_messages.get(s_id) == 0:
                twitch_active_messages.pop(s_id, None)
                twitch_active_stream_ids.pop(s_id, None)

    async def _post_twitch_announcement(self, s_id, s_login, stream_id, stream_data):

        if stream_data is None:
            for attempt in range(3):
                try:
                    streams = [
                        s
                        async for s in self.fetch_streams(user_ids=[s_id])
                        if _helix_stream_is_live(s)
                    ]
                    if streams:
                        stream_data = streams[0]
                        if not stream_id and getattr(stream_data, "id", None):
                            stream_id = str(stream_data.id)
                        break
                except Exception:
                    pass

                if attempt < 2:
                    logger.info(
                        f"   ⏳ Stream data unavailable, retrying in 5s... ({attempt+1}/3)"
                    )
                    await asyncio.sleep(5)

        logger.info(f"📣 Twitch LIVE: {s_login} (Stream: {stream_id})")
        embed = self.build_twitch_embed(s_login, stream_data)
        chan = await discord_channel()
        if not chan:
            twitch_active_messages.pop(s_id, None)
            twitch_active_stream_ids.pop(s_id, None)
            logger.error(f"Failed to announce {s_login}: Discord channel unavailable")
            return False
        try:
            msg = await chan.send(
                content=f"🔴 **{s_login}** is LIVE! https://twitch.tv/{s_login}",
                embed=embed,
            )
        except Exception as e:
            twitch_active_messages.pop(s_id, None)
            twitch_active_stream_ids.pop(s_id, None)
            logger.error(f"Failed to send twitch message to Discord: {e}")
            return False

        # An offline event waits on the same lock, so the placeholder should
        # still be ours. If it is not, this broadcast already ended or was replaced.
        if twitch_active_messages.get(s_id) != 0:
            try:
                await msg.edit(
                    content=None,
                    embed=self._twitch_ended_embed(s_login),
                )
            except Exception as e:
                logger.error(
                    f"Failed to retire {s_login} announcement posted after it ended: {e}"
                )
            return False

        twitch_active_messages[s_id] = msg
        if stream_id:
            twitch_active_stream_ids[s_id] = stream_id

        self._schedule_twitch_check(s_id, s_login)
        await sync_state_to_dynamodb()
        return True

    async def delayed_check(self, s_id: str, s_login: str, delay: int = 3600) -> None:
        try:
            if delay:
                await asyncio.sleep(delay)
            async with _twitch_lock(s_id):
                if s_id not in twitch_active_messages:
                    return

                streams = [
                    s
                    async for s in self.fetch_streams(user_ids=[s_id])
                    if _helix_stream_is_live(s)
                ]
                if not streams:
                    if await self.force_stream_offline(s_id, s_login):
                        await sync_state_to_dynamodb()
                    return

                # Update the stream ID from the API fetch just in case it wasn't caught.
                # Persist a change once the Discord message is in hand. The id is
                # what a later offline event is compared against.
                current_stream_id = getattr(streams[0], "id", None)
                previous_stream_id = twitch_active_stream_ids.get(s_id, "")
                if (
                    current_stream_id
                    and previous_stream_id
                    and _broadcast_is_newer(str(previous_stream_id), str(current_stream_id))
                    is True
                ):
                    # Helix is still listing the previous broadcast. Keep the
                    # id we have and try again on the normal interval.
                    logger.info(
                        "   ℹ️ Not adopting %s stream %s; current is %s",
                        s_login,
                        current_stream_id,
                        previous_stream_id,
                    )
                    self._schedule_twitch_check(s_id, s_login)
                    return
                if current_stream_id:
                    self._set_twitch_stream_id(s_id, current_stream_id)

                msg = await self._resolve_stored_message(twitch_active_messages, s_id)
                if msg is None:
                    twitch_active_messages.pop(s_id, None)
                    twitch_active_stream_ids.pop(s_id, None)
                    return
                if (
                    current_stream_id
                    and str(current_stream_id) != previous_stream_id
                    and not isinstance(msg, int)
                ):
                    await sync_state_to_dynamodb()
                if msg and not isinstance(msg, int):
                    await msg.edit(embed=self.build_twitch_embed(s_login, streams[0]))
                if twitch_active_messages.get(s_id) is not msg:
                    return
                self._schedule_twitch_check(s_id, s_login)

        except asyncio.CancelledError:
            # Task was canceled cleanly; do nothing
            pass
        except Exception as e:
            logger.error(f"Error in delayed check for {s_login}: {e}")
            # Try again in an hour if there was a temporary network error.
            # Skip this when the stream was just marked offline.
            if s_id in twitch_active_messages:
                self._schedule_twitch_check(s_id, s_login)

    def build_twitch_embed(self, login, data):
        if data:
            title = data.title if data.title else "Live Stream"
            game = data.game_name if data.game_name else "Unknown"

            if data.started_at:
                start_unix = int(data.started_at.timestamp())
                desc = f"**{login}** playing **{game}**\n*( started at <t:{start_unix}:t> )*"
            else:
                desc = f"**{login}** playing **{game}**"

            ts = datetime.datetime.now(datetime.timezone.utc)

            # Append a cache-busting parameter (?t=...) so Discord fetches the new frame.
            # Asset objects are always truthy, including when Twitch sent an empty URL.
            thumb_url = None
            thumbnail = data.thumbnail
            if thumbnail and getattr(thumbnail, "base_url", None):
                raw_thumb = thumbnail.url_for(1280, 720)
                if raw_thumb:
                    thumb_url = f"{raw_thumb}?t={int(time.time())}"
        else:
            title = "Live Stream"
            desc = f"**{login}** is LIVE!"
            ts = datetime.datetime.now(datetime.timezone.utc)
            thumb_url = None

        embed = discord.Embed(
            title=title,
            url=f"https://twitch.tv/{login}",
            description=desc,
            color=0x9146FF,
            timestamp=ts,
        )

        embed.set_footer(text="Last Updated")

        if thumb_url:
            embed.set_image(url=thumb_url)

        return embed

    async def reconcile_streamers(self, initial=False):
        global TWITCH_STREAMERS, YOUTUBE_STREAMERS
        items = await asyncio.to_thread(_db_get_streamers)
        if items is None:
            return  # DB error, abort check to preserve current state

        new_tw, new_yt = {}, {}
        for item in items:
            platform = item.get("platform", "").lower()
            cid = str(item.get("channel_id", ""))
            name = item.get("display_name", cid)
            if not cid:
                continue

            if platform == "twitch":
                new_tw[cid] = name
            elif platform == "youtube":
                new_yt[cid] = name

        if initial:
            TWITCH_STREAMERS.clear()
            TWITCH_STREAMERS.update(new_tw)
            YOUTUBE_STREAMERS.clear()
            YOUTUBE_STREAMERS.update(new_yt)
            logger.info(
                f"📋 Loaded {len(TWITCH_STREAMERS)} Twitch and {len(YOUTUBE_STREAMERS)} YouTube streamers from DB."
            )
            return

        added_tw = set(new_tw.keys()) - set(TWITCH_STREAMERS.keys())
        removed_tw = set(TWITCH_STREAMERS.keys()) - set(new_tw.keys())
        added_yt = set(new_yt.keys()) - set(YOUTUBE_STREAMERS.keys())
        removed_yt = set(YOUTUBE_STREAMERS.keys()) - set(new_yt.keys())

        if not any([added_tw, removed_tw, added_yt, removed_yt]):
            # A display-name edit does not add or remove an id, but new alerts
            # should still use the name currently stored in DynamoDB.
            TWITCH_STREAMERS.clear()
            TWITCH_STREAMERS.update(new_tw)
            YOUTUBE_STREAMERS.clear()
            YOUTUBE_STREAMERS.update(new_yt)
            await self._retry_failed_twitch_subs()
            return

        TWITCH_STREAMERS.clear()
        TWITCH_STREAMERS.update(new_tw)
        YOUTUBE_STREAMERS.clear()
        YOUTUBE_STREAMERS.update(new_yt)

        # --- TWITCH RECONCILIATION ---
        if added_tw or removed_tw:
            logger.info(
                f"🔄 Twitch streamers changed. Added: {added_tw}, Removed: {removed_tw}"
            )
            if removed_tw:
                # Drop subscriptions for the removed broadcasters, then resubscribe
                # to whoever is still tracked. Other apps on this client id are kept.
                logger.info("   Dropping removed Twitch EventSubs and resubscribing...")
                # Subscriptions for the channels we still track are left in place.
                # Sweep them in case one went live while subscribe calls were running.
                # The guard keeps a stream that ended during those calls down.
                await self._run_twitch_subscribe_sweep(self.setup_twitch_subs)
            else:
                async def subscribe_added() -> None:
                    for s_id in added_tw:
                        await self._subscribe_twitch(s_id, new_tw[s_id])

                # stream.online does not fire for a broadcast that is already live.
                await self._run_twitch_subscribe_sweep(subscribe_added, added_tw)

        # --- YOUTUBE RECONCILIATION ---
        if added_yt or removed_yt:
            logger.info(
                f"🔄 YouTube streamers changed. Added: {added_yt}, Removed: {removed_yt}"
            )
            for cid in added_yt:
                if not await self._ensure_youtube_sub(cid, new_yt[cid], "subscribe"):
                    self._youtube_wake.set()

            for cid in removed_yt:
                if not await self._ensure_youtube_sub(cid, cid, "unsubscribe"):
                    self._youtube_wake.set()

            # Startup is the only other backfill. A channel added later would
            # otherwise wait for the next WebSub post.
            if added_yt:
                await self.run_youtube_backfill()


@tasks.loop(minutes=90)
async def autosave_state_task():
    await sync_state_to_dynamodb()


@tasks.loop(minutes=10)
async def poll_streamers_task():
    if not twitch_bot:
        return
    try:
        await twitch_bot.reconcile_streamers(initial=False)
    except Exception:
        logger.exception("Streamer reconcile failed")


def _stop_background_tasks() -> None:
    for task in (autosave_state_task, poll_streamers_task):
        if task.is_running():
            task.cancel()
    maint = getattr(twitch_bot, "_youtube_maint_task", None) if twitch_bot else None
    if maint is not None and not maint.done():
        maint.cancel()
    lease = getattr(discord_bot, "_lease_task", None)
    if lease is not None and not lease.done():
        lease.cancel()


def configure_file_logging():
    # systemd's LogsDirectory=discord-twitch creates this folder and gives us write access
    try:
        file_handler = logging.FileHandler(
            "/var/log/discord-twitch/discord-twitch.log", encoding="utf-8"
        )
    except OSError as e:
        logger.warning(f"File logging unavailable ({e}). Continuing with stdout only.")
        return
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)


def _exit(code):
    for handler in logger.handlers:
        handler.flush()
    sys.stdout.flush()
    os._exit(code)


def main() -> None:
    global twitch_bot
    code = 0
    try:
        configure_file_logging()
        load_config()
        twitch_bot = HybridBot()
        # Own the state lease before the webhook server binds.
        asyncio.run(wait_for_lease())
        discord_bot.run(DISCORD_TOKEN)
    except KeyboardInterrupt:
        code = 0
    except Exception as e:
        logger.critical(f"🔥 FATAL ERROR: {e}")
        traceback.print_exc()
        code = 1
    else:
        code = 0
    if code == 0:
        logger.info("Exiting successfully ( End of main )")
    _exit(code)


if __name__ == "__main__":
    main()
