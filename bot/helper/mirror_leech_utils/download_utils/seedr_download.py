from asyncio import sleep
from html import escape
from secrets import token_hex

from pyrogram.enums import ButtonStyle

from .... import LOGGER, bot_loop, task_dict, task_dict_lock, user_data
from ....core.config_manager import Config
from ....core.seedr_client import SeedrClient
from ...ext_utils.bot_utils import new_task
from ...ext_utils.task_manager import (
    check_running_tasks,
    stop_duplicate_check,
    limit_checker,
)
from ...ext_utils.links_utils import is_magnet, is_url
from ...listeners.direct_listener import DirectListener
from ...mirror_leech_utils.status_utils.direct_status import DirectStatus
from ...mirror_leech_utils.status_utils.queue_status import QueueStatus
from ...mirror_leech_utils.status_utils.seedr_status import SeedrStatus
from ...telegram_helper.button_build import ButtonMaker
from ...telegram_helper.message_utils import (
    delete_message,
    edit_message,
    send_message,
    send_status_message,
)

_pending_seedr_retries = {}


def _match_folder(folders, names, known_ids, torrent_gone):
    new_folders = [f for f in folders if f.get("id") not in known_ids]
    for folder in new_folders:
        if folder.get("name") in names:
            return folder
    for folder in folders:
        if folder.get("name") in names:
            return folder
    if torrent_gone and len(new_folders) == 1:
        return new_folders[0]
    return None


async def _build_contents(seedr_client, torrent_download_dir):
    contents = []
    total_size = 0

    async def walk(folder_id, prefix=""):
        nonlocal total_size
        result = await seedr_client.list_contents(folder_id)
        for folder in result.get("folders", []):
            await walk(folder["id"], f"{prefix}/{folder['name']}")
        for file_ in result.get("files", []):
            url = await seedr_client.fetch_file(file_["folder_file_id"])
            file_size = int(file_.get("size", 0) or 0)
            total_size += file_size
            contents.append(
                {
                    "url": url,
                    "filename": file_["name"],
                    "path": prefix.strip("/"),
                    "size": file_size,
                }
            )

    await walk(torrent_download_dir)
    return contents, total_size


async def _delete_seedr_folder(seedr_client, torrent_download_dir):
    if not torrent_download_dir:
        return
    try:
        await seedr_client.delete("folder", torrent_download_dir)
        LOGGER.info(f"Deleted Seedr folder: {torrent_download_dir}")
    except Exception as e:
        LOGGER.error(f"Failed to delete Seedr folder {torrent_download_dir}: {e}")


async def add_seedr_download(listener, path):
    if not isinstance(listener.link, str) or not (
        is_magnet(listener.link) or is_url(listener.link)
    ):
        await listener.on_download_error(
            "Seedr only accepts magnet links or .torrent URLs!"
        )
        return
    torrent_id = None
    torrent_download_dir = None
    gid = token_hex(5)
    user_dict = user_data.get(listener.user_id, {})
    email = user_dict.get("SEEDR_EMAIL") or Config.SEEDR_EMAIL
    password = user_dict.get("SEEDR_PASSWORD") or Config.SEEDR_PASSWORD
    delete_folder = user_dict.get("SEEDR_DELETE_FOLDER", Config.SEEDR_DELETE_FOLDER)
    seedr_client = SeedrClient(email, password)
    try:
        await seedr_client.login()
        log_link = (
            f"{listener.link[:60]}..." if is_magnet(listener.link) else listener.link
        )
        LOGGER.info(f"Adding Seedr Torrent: {log_link}")
        result = await seedr_client.add_torrent(listener.link)
        torrent_id = result.get("torrent_id") or result.get("user_torrent_id")
        if not torrent_id:
            raise ValueError("Failed to obtain Seedr torrent ID!")
        title = result.get("title") or ""
        LOGGER.info(f"Seedr Torrent Added: {torrent_id}")

        status = SeedrStatus(listener, torrent_id, seedr_client)
        async with task_dict_lock:
            task_dict[listener.mid] = status

        await listener.on_download_start()
        if listener.multi <= 1 and not listener.is_rss:
            await send_status_message(listener.message)

        known_folders = {
            f.get("id")
            for f in (await seedr_client.list_contents("0")).get("folders", [])
        }
        folder_names = {title} if title else set()
        torrent_download_dir = None
        not_found_count = 0
        while not listener.is_cancelled:
            await sleep(5)
            result = await seedr_client.list_contents("0")

            torrent = next(
                (
                    t
                    for t in result.get("torrents", [])
                    if t.get("id") == torrent_id
                    or t.get("user_torrent_id") == torrent_id
                ),
                None,
            )
            if torrent is not None:
                not_found_count = 0
                status._info.update(
                    {
                        "name": torrent.get("name", listener.name),
                        "size": torrent.get("size", 0) or 0,
                        "progress": float(torrent.get("progress", 0) or 0),
                        "speed": float(torrent.get("download_rate", 0) or 0),
                        "stopped": int(torrent.get("stopped", 0) or 0),
                    }
                )
                if torrent.get("name"):
                    folder_names.add(torrent["name"])
                warn = str(torrent.get("warnings") or "").strip()
                if warn and warn not in ("[]", "{}"):
                    LOGGER.warning(f"Seedr torrent {torrent_id} warning: {warn}")

            folder = _match_folder(
                result.get("folders", []),
                folder_names,
                known_folders,
                torrent is None,
            )

            if folder is not None:
                folder_contents = await seedr_client.list_contents(folder["id"])
                if folder_contents.get("files") or folder_contents.get("folders"):
                    torrent_download_dir = folder["id"]
                    status._info.update(
                        {
                            "name": title or listener.name,
                            "size": folder.get("size", 0) or 0,
                            "progress": 100.0,
                        }
                    )
                    break
            if torrent is None:
                not_found_count += 1
                if not_found_count >= 36:
                    raise ValueError("Seedr torrent not found in the account!")
                if not_found_count == 1:
                    LOGGER.info(
                        f"Seedr torrent {torrent_id} not visible yet, keeping an eye on it"
                    )

        if not torrent_download_dir or listener.is_cancelled:
            await _delete_seedr_folder(seedr_client, torrent_download_dir)
            return

        contents, total_size = await _build_contents(seedr_client, torrent_download_dir)
        if not contents:
            raise ValueError("Seedr torrent has no files to download!")

        if total_size > 0:
            listener.size = total_size
        else:
            listener.size = status._info.get("size", 0) or 0
        if not listener.name:
            listener.name = status._info.get("name", "")

        msg, button = await stop_duplicate_check(listener)
        if msg:
            await _delete_seedr_folder(seedr_client, torrent_download_dir)
            await listener.on_download_error(msg, button)
            return

        if limit_exceeded := await limit_checker(listener):
            await _delete_seedr_folder(seedr_client, torrent_download_dir)
            await listener.on_download_error(limit_exceeded, is_limit=True)
            return

        add_to_queue, event = await check_running_tasks(listener)
        if add_to_queue:
            LOGGER.info(f"Added to Queue/Download: {listener.name}")
            async with task_dict_lock:
                task_dict[listener.mid] = QueueStatus(listener, gid, "dl")
            if listener.multi <= 1 and not listener.is_rss:
                await send_status_message(listener.message)
            await event.wait()
            if listener.is_cancelled:
                await _delete_seedr_folder(seedr_client, torrent_download_dir)
                return

        path = f"{path}/{listener.name}"
        a2c_opt = {"follow-torrent": "false", "follow-metalink": "false"}
        directListener = DirectListener(path, listener, a2c_opt)

        async with task_dict_lock:
            task_dict[listener.mid] = DirectStatus(listener, directListener, gid)

        if add_to_queue:
            LOGGER.info(f"Start Queued Download from Seedr: {listener.name}")
        else:
            LOGGER.info(f"Download from Seedr: {listener.name}")

        await directListener.download(contents)

        if delete_folder or listener.is_cancelled:
            await _delete_seedr_folder(seedr_client, torrent_download_dir)
    except Exception as e:
        if torrent_id:
            try:
                await seedr_client.delete("torrent", torrent_id)
            except Exception:
                pass
        await _delete_seedr_folder(seedr_client, torrent_download_dir)
        err_msg = f"{e}".strip()
        err_lower = err_msg.lower()
        if "not enough space" in err_lower or "queue is full" in err_lower:
            try:
                _, space_used = await seedr_client.get_space()
            except Exception:
                space_used = 0
            if space_used == 0 and not Config.DISABLE_TORRENTS:
                from .qbit_download import add_qb_torrent

                listener.is_seedr = False
                listener.is_qbit = True
                listener.mode = ("#qBit", listener.mode[1])
                await send_message(
                    listener.message,
                    "⚡ <i>File exceeds Seedr 4GB limit — switching directly to qBittorrent...</i>",
                )
                await add_qb_torrent(
                    listener,
                    path,
                    getattr(listener, "ratio", None),
                    getattr(listener, "seed_time", None),
                )
                return
            retry_id = token_hex(4)
            _pending_seedr_retries[retry_id] = {
                "user_id": listener.user_id,
                "listener": listener,
                "path": path,
            }
            buttons = ButtonMaker()
            buttons.data_button(
                "🧹 Clean Seedr & Retry",
                f"seedrclean {listener.user_id} {retry_id}",
                style=ButtonStyle.PRIMARY,
            )
            if not Config.DISABLE_TORRENTS:
                buttons.data_button(
                    "⚡ Use qBit Directly",
                    f"seedrclean {listener.user_id} qbit {retry_id}",
                )
            buttons.data_button(
                "Cancel",
                f"seedrclean {listener.user_id} cancel {retry_id}",
                style=ButtonStyle.DANGER,
            )
            await send_message(
                listener.message,
                f"⚠️ <b>Seedr Storage Full!</b>\n<code>{escape(err_msg)}</code>\n\nClick <b>Clean Seedr & Retry</b> to clear your Seedr account or <b>Use qBit Directly</b>.",
                buttons.build_menu(2),
            )
            return
        await listener.on_download_error(err_msg)


@new_task
async def seedr_clean_callback(_, query):
    data = query.data.split()
    user_id = query.from_user.id
    if int(data[1]) != user_id:
        await query.answer("Not yours!", show_alert=True)
        return
    if data[2] == "cancel":
        retry_id = data[3] if len(data) > 3 else ""
        _pending_seedr_retries.pop(retry_id, None)
        await query.answer("Cancelled")
        await delete_message(query.message)
        return
    if data[2] == "qbit":
        retry_id = data[3] if len(data) > 3 else ""
        entry = _pending_seedr_retries.pop(retry_id, None)
        if not entry:
            await query.answer("Task expired!", show_alert=True)
            await delete_message(query.message)
            return
        await query.answer("Switching to qBittorrent...")
        await delete_message(query.message)
        from .qbit_download import add_qb_torrent

        listener = entry["listener"]
        listener.is_seedr = False
        listener.is_qbit = True
        bot_loop.create_task(
            add_qb_torrent(
                listener,
                entry["path"],
                getattr(listener, "ratio", None),
                getattr(listener, "seed_time", None),
            )
        )
        return
    retry_id = data[2]
    entry = _pending_seedr_retries.pop(retry_id, None)
    if not entry:
        await query.answer("Task expired!", show_alert=True)
        await delete_message(query.message)
        return
    await query.answer("Cleaning Seedr...")
    await edit_message(query.message, "🧹 <i>Cleaning Seedr storage and retrying...</i>")
    user_dict = user_data.get(user_id, {})
    email = user_dict.get("SEEDR_EMAIL") or Config.SEEDR_EMAIL
    password = user_dict.get("SEEDR_PASSWORD") or Config.SEEDR_PASSWORD
    try:
        sc = SeedrClient(email, password)
        await sc.login()
        await sc.clear_all()
        await delete_message(query.message)
        bot_loop.create_task(add_seedr_download(entry["listener"], entry["path"]))
    except Exception as e:
        await edit_message(
            query.message,
            f"❌ <b>Failed to clean Seedr:</b> <code>{escape(str(e))}</code>",
        )
