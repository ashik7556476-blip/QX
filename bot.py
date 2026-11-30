# -*- coding: utf-8 -*-
import os
import sys
import time
import concurrent.futures
import asyncio
import logging
import datetime
import re
from pathlib import Path
import builtins
from unittest.mock import patch
from functools import wraps
from typing import Optional, Dict, Any, Tuple, List
from dotenv import load_dotenv

try:
    import pyromod  # noqa: F401
except ImportError:
    pass

USER_AGENT = "Mozilla/5.0 (X11; Ubuntu; Linux x86_64; rv:109.0) Gecko/20100101 Firefox/119.0"

try:
    from pyrogram import Client, filters
    from pyrogram.types import (
        InlineKeyboardMarkup, InlineKeyboardButton, Message, CallbackQuery,
        ForceReply
    )
    from pyrogram import enums
    from pyrogram.errors import UserIsBlocked, FloodWait, InputUserDeactivated, UserDeactivated
except ImportError:
    print("Error: Pyrofork not found. Install it: pip install pyrofork tgcrypto")
    sys.exit(1)

try:
    import motor.motor_asyncio
except ImportError:
    print("Error: Motor not found. Install it: pip install motor")
    sys.exit(1)

try:
    from colorama import init, Fore, Style
    init(autoreset=True)
except ImportError:
    print("Colorama not found. Installing it is recommended: pip install colorama")
    class DummyStyle:
        def __getattr__(self, name): return ""
    Fore = DummyStyle()
    Style = DummyStyle()

# --- pyquotex Imports ---
try:
    from quotexapi.stable_api import Quotex
    from quotexapi.utils.processor import get_color  # Optional
except ImportError as e:
    print(f"{Fore.RED}Error: pyquotex library not found or import failed: {e}")
    print(f"{Fore.YELLOW}Please install it via pip:")
    print(f"{Fore.CYAN}pip install git+https://github.com/cleitonleonel/pyquotex.git")
    sys.exit(1)
except Exception as e:
    print(f"{Fore.RED}Error during pyquotex import or patching setup: {e}")
    sys.exit(1)

load_dotenv()

API_ID = int(os.getenv("API_ID", 12345678))
API_HASH = os.getenv("API_HASH", "your_api_hash")
BOT_TOKEN = os.getenv("BOT_TOKEN", "your_bot_token")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017/")
OWNER_ID = int(os.getenv("OWNER_ID", 987654321))

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - [%(filename)s:%(lineno)d] - %(message)s')
logger = logging.getLogger(__name__)
logging.getLogger("pyrofork").setLevel(logging.WARNING)

try:
    import dns.resolver
    if hasattr(dns.resolver, 'get_default_resolver'):
        dns.resolver.get_default_resolver().nameservers = ['8.8.8.8', '1.1.1.1']
    else:
        dns.resolver.default_resolver = dns.resolver.Resolver(configure=False)
        dns.resolver.default_resolver.nameservers = ['8.8.8.8', '1.1.1.1']
    logger.info("Applied DNS resolver patch.")
except ImportError:
    logger.warning("dnspython not installed. Skipping DNS resolver patch.")
except Exception as e:
    logger.error(f"Error applying DNS resolver patch: {e}")

# --- Global Variables & Bot Initialization ---
bot_instance: Optional[Client] = None
db = None
main_event_loop = None
users_db = None
quotex_accounts_db = None
trade_settings_db = None

active_otp_requests: Dict[int, Dict[str, Any]] = {}
pending_pin_futures: Dict[int, asyncio.Future] = {}
user_states: Dict[int, str] = {}

DEFAULT_TRADE_AMOUNT = 5
DEFAULT_TRADE_DURATION = 60
DEFAULT_TRADE_MODE = "TIMER"
DEFAULT_CANDLE_SIZE = 60
DEFAULT_SERVICE_STATUS = False

MARTINGALE_MULTIPLIER = 2.0
MAX_CONSECUTIVE_LOSSES = 3
COOLDOWN_MINUTES = 3


async def setup_database():
    global db, users_db, quotex_accounts_db, trade_settings_db
    try:
        client = motor.motor_asyncio.AsyncIOMotorClient(MONGO_URI)
        db = client['quotexTraderBot']
        users_db = db['users']
        quotex_accounts_db = db['quotex_accounts']
        trade_settings_db = db['trade_settings']
        await users_db.create_index("user_id", unique=True)
        await quotex_accounts_db.create_index([("user_id", 1), ("email", 1)], unique=True)
        await trade_settings_db.create_index("account_doc_id", unique=True)
        logger.info("Database connection successful and collections initialized.")
    except Exception as e:
        logger.error(f"Failed to connect to MongoDB: {e}", exc_info=True)
        sys.exit(1)


async def add_user_if_not_exists(user_id: int):
    if users_db is None:
        logger.error("Users DB not initialized.")
        return None
    user_data = await users_db.find_one({"user_id": user_id})
    if not user_data:
        is_owner = (user_id == OWNER_ID)
        new_user = {
            "user_id": user_id,
            "is_sudo": is_owner,
            "is_premium": is_owner,
            "join_date": datetime.datetime.now(datetime.timezone.utc)
        }
        await users_db.insert_one(new_user)
        logger.info(f"New user added to DB: {user_id}")
        return new_user
    return user_data


async def get_user(user_id: int):
    if users_db is None:
        return None
    return await users_db.find_one({"user_id": user_id})


async def is_sudo_user(user_id: int) -> bool:
    if user_id == OWNER_ID:
        return True
    if users_db is None:
        return False
    user_data = await users_db.find_one({"user_id": user_id})
    return bool(user_data and user_data.get("is_sudo", False))


async def is_premium_user(user_id: int) -> bool:
    if user_id == OWNER_ID:
        return True
    if users_db is None:
        return False
    user_data = await users_db.find_one({"user_id": user_id})
    return bool(user_data and (user_data.get("is_premium", False) or user_data.get("is_sudo", False)))


async def set_user_role(target_user_id: int, role: str, status: bool):
    if users_db is None or role not in ["is_sudo", "is_premium"]:
        return False
    result = await users_db.update_one(
        {"user_id": target_user_id},
        {"$set": {role: status}}
    )
    return result.modified_count > 0


async def get_all_user_ids() -> list[int]:
    if users_db is None:
        return []
    users_cursor = users_db.find({}, {"_id": 0, "user_id": 1})
    return [user["user_id"] async for user in users_cursor]


async def get_role_user_ids(role: str) -> list[int]:
    if users_db is None or role not in ["is_sudo", "is_premium"]:
        return []
    users_cursor = users_db.find({role: True}, {"_id": 0, "user_id": 1})
    return [user["user_id"] async for user in users_cursor]


async def add_quotex_account(user_id: int, email: str, password: str):
    if quotex_accounts_db is None:
        return False
    try:
        await quotex_accounts_db.insert_one({
            "user_id": user_id,
            "email": email.lower(),
            "password": password,
            "added_date": datetime.datetime.now(datetime.timezone.utc)
        })
        return True
    except Exception as e:
        logger.warning(f"Failed to add Quotex account {email} for user {user_id}: {e}")
        return False


async def get_user_quotex_accounts(user_id: int) -> List[Dict[str, Any]]:
    if quotex_accounts_db is None:
        return []
    accounts_cursor = quotex_accounts_db.find({"user_id": user_id}, {"_id": 1, "email": 1})
    return await accounts_cursor.to_list(length=None)


async def get_quotex_account_details(account_doc_id: str) -> Optional[Dict[str, Any]]:
    from bson import ObjectId
    if quotex_accounts_db is None:
        return None
    try:
        return await quotex_accounts_db.find_one({"_id": ObjectId(account_doc_id)})
    except Exception:
        return None


async def delete_quotex_account(account_doc_id: str) -> bool:
    from bson import ObjectId
    if quotex_accounts_db is None or trade_settings_db is None:
        return False
    try:
        delete_acc_result = await quotex_accounts_db.delete_one({"_id": ObjectId(account_doc_id)})
        await trade_settings_db.delete_many({"account_doc_id": ObjectId(account_doc_id)})
        return delete_acc_result.deleted_count > 0
    except Exception as e:
        logger.error(f"Error deleting account {account_doc_id}: {e}", exc_info=True)
        return False


async def get_or_create_trade_settings(account_doc_id: str) -> Dict[str, Any]:
    from bson import ObjectId
    if trade_settings_db is None:
        raise ConnectionError("Trade settings DB not initialized.")
    settings = await trade_settings_db.find_one({"account_doc_id": ObjectId(account_doc_id)})
    if not settings:
        settings = {
            "account_doc_id": ObjectId(account_doc_id),
            "account_mode": "PRACTICE",
            "trade_mode": DEFAULT_TRADE_MODE,
            "candle_size": DEFAULT_CANDLE_SIZE,
            "service_status": DEFAULT_SERVICE_STATUS,
            "assets": [],
            "martingale_state": {},
            "cooldown_until": 0.0,
            "last_updated": datetime.datetime.now(datetime.timezone.utc)
        }
        await trade_settings_db.insert_one(settings)
        logger.info(f"Created default trade settings for account_doc_id {account_doc_id}")

    defaults = {
        "account_mode": "PRACTICE",
        "trade_mode": DEFAULT_TRADE_MODE,
        "candle_size": DEFAULT_CANDLE_SIZE,
        "service_status": DEFAULT_SERVICE_STATUS,
        "assets": [],
        "martingale_state": {},
        "cooldown_until": 0.0
    }
    updated = False
    for key, default_value in defaults.items():
        if key not in settings:
            settings[key] = default_value
            updated = True
    if updated:
        await update_trade_setting(account_doc_id, settings)
    return settings


async def update_trade_setting(account_doc_id: str, update_data: dict):
    from bson import ObjectId
    if trade_settings_db is None:
        return False
    update_data["last_updated"] = datetime.datetime.now(datetime.timezone.utc)
    result = await trade_settings_db.update_one(
        {"account_doc_id": ObjectId(account_doc_id)},
        {"$set": update_data},
        upsert=True
    )
    return result.modified_count > 0 or result.upserted_id is not None


def owner_only(func):
    @wraps(func)
    async def wrapper(client: Client, update: Message | CallbackQuery):
        user_id = update.from_user.id
        if user_id != OWNER_ID:
            if isinstance(update, Message):
                await update.reply_text("⛔️ Access Denied: Only the bot owner can use this command.")
            elif isinstance(update, CallbackQuery):
                await update.answer("⛔️ Access Denied: Owner only.", show_alert=True)
            return None
        return await func(client, update)
    return wrapper


def sudo_only(func):
    @wraps(func)
    async def wrapper(client: Client, update: Message | CallbackQuery):
        user_id = update.from_user.id
        if not await is_sudo_user(user_id):
            if isinstance(update, Message):
                await update.reply_text("⛔️ Access Denied: You need Sudo privileges for this.")
            elif isinstance(update, CallbackQuery):
                await update.answer("⛔️ Access Denied: Sudo privileges required.", show_alert=True)
            return None
        return await func(client, update)
    return wrapper


def premium_only(func):
    @wraps(func)
    async def wrapper(client: Client, update: Message | CallbackQuery):
        user_id = update.from_user.id
        if not await is_premium_user(user_id):
            if isinstance(update, Message):
                await update.reply_text("⛔️ Access Denied: This feature requires a Premium subscription or Sudo privileges.")
            elif isinstance(update, CallbackQuery):
                await update.answer("⛔️ Access Denied: Premium or Sudo required.", show_alert=True)
            return None
        return await func(client, update)
    return wrapper


async def handle_potential_pin_input(prompt: str) -> Optional[str]:
    target_prompt = "Insira o código PIN que acabamos de enviar para o seu e-mail:"
    logger.debug(f"handle_potential_pin_input received prompt: '{prompt}'")

    if target_prompt in prompt:
        logger.critical(f"--- !!! BUILTIN INPUT PATCH TRIGGERED FOR PIN !!! Prompt: '{prompt}'")
        global bot_instance, active_otp_requests, pending_pin_futures

        user_id = None
        qx_client_instance = None
        for uid, data in active_otp_requests.items():
            user_id = uid
            qx_client_instance = data.get('qx_client')
            break

        if not bot_instance:
            logger.error("CRITICAL: Cannot ask for PIN via patched input - bot_instance is None!")
            return None
        if not user_id:
            logger.error("CRITICAL: Cannot ask for PIN via patched input - no user_id found in active_otp_requests.")
            return None
        if not qx_client_instance:
            logger.error(f"CRITICAL: Cannot ask for PIN via patched input - no qx_client found for user {user_id}.")
            return None

        loop = asyncio.get_running_loop()
        fut = loop.create_future()
        pending_pin_futures[user_id] = fut
        try:
            await bot_instance.send_message(
                chat_id=user_id,
                text=(
                    f"❗️ **QUOTEX 2FA REQUIRED** ❗️\n\n"
                    f"To log in to `{qx_client_instance.email}`, Quotex needs the PIN code sent to your email.\n\n"
                    f"**Prompt:**\n`{prompt}`\n\n"
                    f"➡️ Please send the **PIN code** in chat within 120 seconds."
                )
            )
            pin_code = await asyncio.wait_for(fut, timeout=120)
            return (pin_code or "").strip()
        except asyncio.TimeoutError:
            logger.error(f"Timeout waiting for PIN from user {user_id}.")
            try:
                await bot_instance.send_message(user_id, "⏳ PIN request timed out. Login failed.")
            except Exception:
                pass
            return ""
        except Exception as e:
            logger.error(f"Error while getting PIN from {user_id}: {e}", exc_info=True)
            raise ConnectionError("Failed to get PIN via Telegram interaction.") from e
        finally:
            pending_pin_futures.pop(user_id, None)
    else:
        logger.warning(f"Patched input called with UNEXPECTED prompt: '{prompt}'. Falling back to original input.")
        return original_builtin_input(prompt)


original_builtin_input = builtins.input
patch_state = {'expecting_pin': False}


def input_wrapper(prompt=""):
    global patch_state
    target_prompt_substr = "Insira o código PIN"
    if target_prompt_substr in prompt and patch_state.get('expecting_pin', False):
        if not main_event_loop or not main_event_loop.is_running():
            raise RuntimeError("Cannot handle PIN input: Main event loop not running.")
        coro = handle_potential_pin_input(prompt)
        future = asyncio.run_coroutine_threadsafe(coro, main_event_loop)
        try:
            pin_result = future.result(timeout=130)
            return pin_result if pin_result is not None else ""
        except concurrent.futures.TimeoutError:
            raise TimeoutError("Timed out waiting for PIN input via Telegram.") from None
        except Exception as e:
            raise ConnectionError("Failed to get PIN via Telegram interaction.") from e
    else:
        return original_builtin_input(prompt)


active_quotex_clients: Dict[str, Quotex] = {}


async def get_quotex_client(user_id: int, account_doc_id: str, interaction_type: str = "info") -> Tuple[Optional[Quotex], str]:
    global active_quotex_clients, active_otp_requests, bot_instance, patch_state

    if account_doc_id in active_quotex_clients:
        logger.info(f"Reusing cached client for {account_doc_id}")
        return active_quotex_clients[account_doc_id], "Reused existing client (cache)."

    account_details = await get_quotex_account_details(account_doc_id)
    if not account_details:
        return None, "Quotex account details not found in DB."
    email = account_details["email"]
    password = account_details["password"]

    qx_client: Optional[Quotex] = None
    connection_check = False
    connection_reason = "Initialization error"
    patcher = None
    is_patched = False

    try:
        patcher = patch('builtins.input', input_wrapper)
        patcher.start()
        is_patched = True

        qx_client = Quotex(email=email, password=password)
        if not bot_instance:
            raise ConnectionAbortedError("Bot instance not available for OTP context.")
        active_otp_requests[user_id] = {'qx_client': qx_client, 'doc_id': account_doc_id}
        patch_state['expecting_pin'] = True

        def connect_in_thread():
            return asyncio.run(qx_client.connect())

        with concurrent.futures.ThreadPoolExecutor() as executor:
            future = executor.submit(connect_in_thread)
            try:
                connection_check, connection_reason = await asyncio.wait_for(
                    asyncio.wrap_future(future),
                    timeout=180.0
                )
            except asyncio.TimeoutError:
                connection_check, connection_reason = False, "Timeout during connection"
            except Exception as e:
                logger.error(f"Error during connection in thread: {e}", exc_info=True)
                connection_check, connection_reason = False, str(e)

        patch_state['expecting_pin'] = False

        if connection_check:
            settings = await get_or_create_trade_settings(account_doc_id)
            account_mode = settings.get("account_mode", "PRACTICE")
            try:
                qx_client.change_account(account_mode)
            except Exception as e_mode:
                logger.error(f"Failed to switch account {email} to {account_mode}: {e_mode}", exc_info=True)
                active_quotex_clients[account_doc_id] = qx_client
                return qx_client, f"Connected but failed to switch to {account_mode} mode."

            active_quotex_clients[account_doc_id] = qx_client
            return qx_client, f"Connected successfully in {account_mode} mode."
        else:
            reason_str = str(connection_reason) if connection_reason else "Unknown reason"
            if "Invalid credentials" in reason_str and interaction_type == "login_attempt":
                await delete_quotex_account(account_doc_id)
                return None, "Connection Failed: Invalid Credentials. Removed entry."
            elif "check your email" in reason_str.lower() or "verifique seu e-mail" in reason_str.lower() or "pin" in reason_str.lower():
                return None, f"Connection Failed: Authentication error ({reason_str}). Check PIN/email or account status."
            elif "Token rejected" in reason_str:
                return None, "Connection Failed: Token rejected. Session deleted."
            else:
                return None, f"Connection Failed: {reason_str}"
    except Exception as e:
        logger.error(f"Unexpected error during Quotex connect/setup for {email}: {e}", exc_info=True)
        patch_state['expecting_pin'] = False
        if qx_client:
            try:
                await qx_client.close()
            except Exception:
                pass
        return None, f"Connection Failed: An unexpected error occurred ({type(e).__name__})."
    finally:
        patch_state['expecting_pin'] = False
        if is_patched and patcher:
            try:
                patcher.stop()
            except Exception as stop_err:
                logger.error(f"Error stopping patch: {stop_err}")
        if user_id in active_otp_requests and active_otp_requests[user_id].get('doc_id') == account_doc_id:
            del active_otp_requests[user_id]


async def disconnect_quotex_client(account_doc_id: str):
    global active_quotex_clients
    if account_doc_id in active_quotex_clients:
        client = active_quotex_clients[account_doc_id]
        try:
            await client.close()
        except Exception as e:
            logger.warning(f"Error closing Quotex client for {account_doc_id}: {e}")
        del active_quotex_clients[account_doc_id]


async def main_menu_keyboard(user_id: int) -> InlineKeyboardMarkup:
    keyboard = [
        [InlineKeyboardButton("➕ Add Quotex Account", callback_data="quotex_add")],
        [InlineKeyboardButton("👤 My Quotex Accounts", callback_data="quotex_list")],
        [InlineKeyboardButton("⚙️ Settings", callback_data="settings_main")],
        [InlineKeyboardButton("Trading Dashboard", callback_data="trade_dashboard")],
    ]
    if await is_sudo_user(user_id):
        keyboard.append([InlineKeyboardButton("👑 Admin Panel", callback_data="admin_panel")])
    keyboard.append([InlineKeyboardButton("❓ Help", callback_data="help")])
    return InlineKeyboardMarkup(keyboard)


def back_button(callback_data="main_menu"):
    return [InlineKeyboardButton("⬅️ Back", callback_data=callback_data)]


def account_management_keyboard(account_doc_id: str, settings: Dict) -> InlineKeyboardMarkup:
    trading_status = "ON" if settings.get('service_status', False) else "OFF"
    toggle_trading_text = "🔴 Stop Trading" if trading_status == "ON" else "🟢 Start Trading"

    keyboard = [
        [
            InlineKeyboardButton("📊 Get Profile", callback_data=f"qx_profile:{account_doc_id}"),
            InlineKeyboardButton("💰 Get Balance", callback_data=f"qx_balance:{account_doc_id}")
        ],
        [
            InlineKeyboardButton("💱 Manage Assets", callback_data=f"asset_manage:{account_doc_id}"),
            InlineKeyboardButton(f"Mode: {settings.get('trade_mode', 'N/A')}", callback_data=f"set_tmode:{account_doc_id}"),
        ],
        [
            InlineKeyboardButton(f"Candle: {settings.get('candle_size', 'N/A')}s", callback_data=f"set_csize:{account_doc_id}"),
            InlineKeyboardButton(f"Acct: {settings.get('account_mode', 'N/A')}", callback_data=f"set_amode:{account_doc_id}"),
        ],
        [
            InlineKeyboardButton(toggle_trading_text, callback_data=f"toggle_trade:{account_doc_id}"),
        ],
        [InlineKeyboardButton("🗑 Delete Account", callback_data=f"qx_delete_confirm:{account_doc_id}")],
        back_button("quotex_list")
    ]
    return InlineKeyboardMarkup(keyboard)


def admin_panel_keyboard() -> InlineKeyboardMarkup:
    keyboard = [
        [
            InlineKeyboardButton("📢 Broadcast", callback_data="admin_broadcast"),
            InlineKeyboardButton("👥 List Users", callback_data="admin_list_users")
        ],
        [
            InlineKeyboardButton("⭐ Manage Sudo", callback_data="admin_manage_sudo"),
            InlineKeyboardButton("💎 Manage Premium", callback_data="admin_manage_premium")
        ],
        back_button("main_menu")
    ]
    return InlineKeyboardMarkup(keyboard)


def manage_role_keyboard(role_name: str) -> InlineKeyboardMarkup:
    role_prefix = role_name.lower()
    keyboard = [
        [
            InlineKeyboardButton(f"➕ Add {role_name}", callback_data=f"admin_add_{role_prefix}"),
            InlineKeyboardButton(f"➖ Remove {role_name}", callback_data=f"admin_remove_{role_prefix}")
        ],
        [
            InlineKeyboardButton(f"📄 List {role_name} Users", callback_data=f"admin_list_{role_prefix}")
        ],
        back_button("admin_panel")
    ]
    return InlineKeyboardMarkup(keyboard)


@Client.on_message(filters.command("start") & filters.private)
async def start_command(client: Client, message: Message):
    global bot_instance
    if not bot_instance:
        bot_instance = client
    user_id = message.from_user.id
    await add_user_if_not_exists(user_id)
    welcome_text = (
        f"👋 **Welcome**\n\n"
        f"Welcome, {message.from_user.mention}!\n\n"
        f"This bot helps you interact with your Quotex account(s).\n\n"
        f"Use the buttons below to navigate."
    )
    await message.reply_text(welcome_text, reply_markup=await main_menu_keyboard(user_id), quote=True)


@Client.on_message(filters.command("help") & filters.private)
async def help_command(client: Client, message: Message):
    help_text = (
        "**ℹ️ Bot Help & Information**\n\n"
        "- Add and manage multiple Quotex accounts.\n"
        "- Check account profile and balance.\n"
        "- Manage assets for trading.\n"
        "- Configure trade settings (Mode, Candle Size, Account Type).\n"
        "- Toggle automated trading (Premium feature).\n"
        "- (Admin) Manage users and broadcast messages."
    )
    await message.reply_text(help_text, reply_markup=InlineKeyboardMarkup([back_button("main_menu")]), quote=True)


@Client.on_message(filters.command("broadcast") & filters.private)
@owner_only
async def broadcast_command_handler(client: Client, message: Message):
    global user_states
    user_id = message.from_user.id
    user_states[user_id] = "waiting_broadcast_message"
    await message.reply_text(
        "Okay, send me the message you want to broadcast.\nSend /cancel to abort.",
        reply_markup=ForceReply(selective=True),
        quote=True
    )


@Client.on_callback_query()
async def callback_query_handler(client: Client, callback_query: CallbackQuery):
    global bot_instance
    if not bot_instance:
        bot_instance = client

    user_id = callback_query.from_user.id
    data = callback_query.data
    message = callback_query.message

    try:
        await callback_query.answer()
    except Exception as e:
        logger.warning(f"Failed to answer callback query: {e}")

    if data == "main_menu":
        await message.edit_text(
            f"👋 Welcome back, {callback_query.from_user.mention}!\n\nChoose an option:",
            reply_markup=await main_menu_keyboard(user_id)
        )
    elif data == "help":
        await message.edit_text(
            "**ℹ️ Bot Help & Information**\n\nManage Quotex accounts, assets, settings, and trading.",
            reply_markup=InlineKeyboardMarkup([back_button("main_menu")])
        )
    elif data == "quotex_add":
        await callback_query.message.reply_text(
            "Let's add a new Quotex account.\nPlease reply with the **Email Address** for the account.\nSend /cancel to abort.",
            reply_markup=ForceReply(selective=True)
        )
        user_states[user_id] = "waiting_qx_email"
    elif data == "quotex_list":
        accounts = await get_user_quotex_accounts(user_id)
        if not accounts:
            await message.edit_text(
                "You haven't added any Quotex accounts yet.",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("➕ Add Account Now", callback_data="quotex_add")],
                    back_button("main_menu")
                ])
            )
        else:
            keyboard = [
                [InlineKeyboardButton(f"👤 {acc['email']}", callback_data=f"qx_manage:{str(acc['_id'])}")]
                for acc in accounts
            ]
            keyboard.append(back_button("main_menu"))
            await message.edit_text("Select a Quotex account to manage:", reply_markup=InlineKeyboardMarkup(keyboard))
    elif data.startswith("qx_manage:"):
        account_doc_id = data.split(":")[1]
        account_details = await get_quotex_account_details(account_doc_id)
        if not account_details or account_details["user_id"] != user_id:
            await message.edit_text("Error: Account not found or access denied.", reply_markup=InlineKeyboardMarkup([back_button("quotex_list")]))
            return
        settings = await get_or_create_trade_settings(account_doc_id)
        await message.edit_text(
            f"Managing account: **{account_details['email']}**\nSelect an action:",
            reply_markup=account_management_keyboard(account_doc_id, settings)
        )
    elif data.startswith("qx_profile:") or data.startswith("qx_balance:"):
        action = "profile" if data.startswith("qx_profile:") else "balance"
        account_doc_id = data.split(":")[1]
        account_details = await get_quotex_account_details(account_doc_id)
        if not account_details or account_details["user_id"] != user_id:
            await message.edit_text("Error: Account not found or access denied.", reply_markup=InlineKeyboardMarkup([back_button(f"qx_manage:{account_doc_id}")]))
            return

        await callback_query.edit_message_text("🔄 Connecting to Quotex and fetching data...")
        qx_client, status_msg = await get_quotex_client(user_id, account_doc_id, interaction_type=action)
        text = f"Managing account: **{account_details['email']}**\nStatus: {status_msg}\n\n"
        settings = await get_or_create_trade_settings(account_doc_id)

        if qx_client:
            try:
                profile = await qx_client.get_profile()
                if profile:
                    if action == "profile":
                        text += (
                            f"**🆔 ID: `{profile.profile_id}`**\n"
                            f"**💰 Current Balance:**\n\n"
                            f" - 🪙 Demo: `{float(profile.demo_balance)}`\n"
                            f" - 💵 Real: `{float(profile.live_balance):.2f}`\n"
                            f"**👤 User Name: {profile.nick_name}**\n"
                            f"**🖼️ Avatar: {profile.avatar}**\n"
                            f"**🌍 Country: {profile.country_name}**\n"
                        )
                    else:
                        text += f"**💰 Current Balance:**\n\n - Demo: `{profile.demo_balance}`\n - Real: `{profile.live_balance}`"
                else:
                    text += "❌ Failed to retrieve profile/balance details."
            except Exception as e:
                text += f"❌ Error getting {action} data: {e}"
                logger.error(f"Error during Quotex {action} for {account_doc_id}: {e}", exc_info=True)
        else:
            text += "\nCould not perform action."

        await message.edit_text(text, reply_markup=account_management_keyboard(account_doc_id, settings))
    elif data.startswith("asset_manage:"):
        account_doc_id = data.split(":")[1]
        settings = await get_or_create_trade_settings(account_doc_id)
        assets = settings.get("assets", [])
        text = "**💱 Asset Management for Account**\n"
        if not assets:
            text += "\nNo assets configured yet."
        else:
            text += "\nCurrent Assets:\n"
            for i, asset in enumerate(assets):
                text += f"{i+1}. `{asset['name']}` (Amt: {asset['amount']}, Dur: {asset['duration']}s)\n"
        keyboard = [[InlineKeyboardButton("➕ Add Asset", callback_data=f"asset_add:{account_doc_id}")]]
        if assets:
            keyboard.append([InlineKeyboardButton("➖ Remove Asset", callback_data=f"asset_remove_select:{account_doc_id}")])
        keyboard.append(back_button(f"qx_manage:{account_doc_id}"))
        await message.edit_text(text, reply_markup=InlineKeyboardMarkup(keyboard))
    elif data.startswith("asset_add:"):
        account_doc_id = data.split(":")[1]
        user_states[user_id] = f"waiting_asset_add:{account_doc_id}"
        await message.reply_text(
            f"Enter asset details: `ASSET_NAME,Amount,Duration`\nExample: `EURUSD_otc,{DEFAULT_TRADE_AMOUNT},{DEFAULT_TRADE_DURATION}`\nSend /cancel to abort.",
            reply_markup=ForceReply(selective=True)
        )
    elif data.startswith("asset_remove_select:"):
        account_doc_id = data.split(":")[1]
        settings = await get_or_create_trade_settings(account_doc_id)
        assets = settings.get("assets", [])
        if not assets:
            await message.edit_text("No assets to remove.", reply_markup=InlineKeyboardMarkup([back_button(f"asset_manage:{account_doc_id}")]))
            return
        keyboard = [
            [InlineKeyboardButton(f"❌ Remove {asset['name']}", callback_data=f"asset_remove_confirm:{account_doc_id}:{i}")]
            for i, asset in enumerate(assets)
        ]
        keyboard.append(back_button(f"asset_manage:{account_doc_id}"))
        await message.edit_text("Select the asset to remove:", reply_markup=InlineKeyboardMarkup(keyboard))
    elif data.startswith("asset_remove_confirm:"):
        parts = data.split(":")
        account_doc_id = parts[1]
        asset_index = int(parts[2])
        settings = await get_or_create_trade_settings(account_doc_id)
        assets = settings.get("assets", [])
        if 0 <= asset_index < len(assets):
            removed_asset = assets.pop(asset_index)
            await update_trade_setting(account_doc_id, {"assets": assets})
            await callback_query.answer(f"Removed asset: {removed_asset['name']}", show_alert=True)
            await message.edit_text(
                f"Removed `{removed_asset['name']}`.",
                reply_markup=InlineKeyboardMarkup([back_button(f"asset_manage:{account_doc_id}")])
            )
    elif data.startswith("set_tmode:"):
        account_doc_id = data.split(":")[1]
        settings = await get_or_create_trade_settings(account_doc_id)
        current_mode = settings.get('trade_mode', DEFAULT_TRADE_MODE)
        keyboard = [
            [
                InlineKeyboardButton(f"{'✅ ' if current_mode == 'TIMER' else ''}TIMER", callback_data=f"tmode_set:{account_doc_id}:TIMER"),
                InlineKeyboardButton(f"{'✅ ' if current_mode == 'TIME' else ''}TIME", callback_data=f"tmode_set:{account_doc_id}:TIME"),
            ],
            back_button(f"qx_manage:{account_doc_id}")
        ]
        await message.edit_text("Select Trade Mode:", reply_markup=InlineKeyboardMarkup(keyboard))
    elif data.startswith("tmode_set:"):
        parts = data.split(":")
        account_doc_id, new_mode = parts[1], parts[2]
        if new_mode in ["TIMER", "TIME"]:
            await update_trade_setting(account_doc_id, {"trade_mode": new_mode})
            account_details = await get_quotex_account_details(account_doc_id)
            settings = await get_or_create_trade_settings(account_doc_id)
            await message.edit_text(
                f"Managing account: **{account_details['email']}**\nTrade mode set to `{new_mode}`.",
                reply_markup=account_management_keyboard(account_doc_id, settings)
            )
    elif data.startswith("set_csize:"):
        account_doc_id = data.split(":")[1]
        user_states[user_id] = f"waiting_candle_size:{account_doc_id}"
        settings = await get_or_create_trade_settings(account_doc_id)
        await message.reply_text(
            f"Enter new **Candle Size** in seconds (Current: `{settings.get('candle_size', DEFAULT_CANDLE_SIZE)}`s).\nSend /cancel to abort.",
            reply_markup=ForceReply(selective=True)
        )
    elif data.startswith("set_amode:"):
        account_doc_id = data.split(":")[1]
        settings = await get_or_create_trade_settings(account_doc_id)
        current_mode = settings.get('account_mode', "PRACTICE")
        keyboard = [
            [
                InlineKeyboardButton(f"{'✅ ' if current_mode == 'PRACTICE' else ''}PRACTICE", callback_data=f"amode_set:{account_doc_id}:PRACTICE"),
                InlineKeyboardButton(f"{'✅ ' if current_mode == 'REAL' else ''}REAL", callback_data=f"amode_set:{account_doc_id}:REAL"),
            ],
            back_button(f"qx_manage:{account_doc_id}")
        ]
        await message.edit_text("Select Account Type:", reply_markup=InlineKeyboardMarkup(keyboard))
    elif data.startswith("amode_set:"):
        parts = data.split(":")
        account_doc_id, new_mode = parts[1], parts[2]
        if new_mode in ["PRACTICE", "REAL"]:
            await update_trade_setting(account_doc_id, {"account_mode": new_mode})
            if account_doc_id in active_quotex_clients:
                try:
                    active_quotex_clients[account_doc_id].change_account(new_mode)
                except Exception as e_mode:
                    logger.warning(f"Failed updating active client mode: {e_mode}")
            account_details = await get_quotex_account_details(account_doc_id)
            settings = await get_or_create_trade_settings(account_doc_id)
            await message.edit_text(
                f"Managing account: **{account_details['email']}**\nAccount mode set to `{new_mode}`.",
                reply_markup=account_management_keyboard(account_doc_id, settings)
            )
    elif data.startswith("toggle_trade:"):
        account_doc_id = data.split(":")[1]
        settings = await get_or_create_trade_settings(account_doc_id)
        new_status = not settings.get('service_status', False)
        if new_status:
            if not await is_premium_user(user_id):
                await callback_query.answer("Trading requires Premium/Sudo.", show_alert=True)
                await update_trade_setting(account_doc_id, {"service_status": False})
                return
            action_result = await start_trading_task(user_id, account_doc_id)
            answer_text = "Trading service started" if action_result else "Failed to start (check assets/logs)"
        else:
            await stop_trading_task(account_doc_id)
            answer_text = "Trading service stopped"
        await callback_query.answer(answer_text)
        account_details = await get_quotex_account_details(account_doc_id)
        refreshed_settings = await get_or_create_trade_settings(account_doc_id)
        final_status_text = "ON" if refreshed_settings.get("service_status", False) else "OFF"
        await message.edit_text(
            f"Managing account: **{account_details.get('email', 'N/A')}**\nTrading is now **{final_status_text}**.",
            reply_markup=account_management_keyboard(account_doc_id, refreshed_settings)
        )
    elif data.startswith("qx_delete_confirm:"):
        account_doc_id = data.split(":")[1]
        account_details = await get_quotex_account_details(account_doc_id)
        if not account_details or account_details["user_id"] != user_id:
            await message.edit_text("Error: Account not found.", reply_markup=InlineKeyboardMarkup([back_button("quotex_list")]))
            return
        keyboard = [
            [InlineKeyboardButton("❗️ YES, DELETE IT", callback_data=f"qx_delete_do:{account_doc_id}")],
            back_button(f"qx_manage:{account_doc_id}")
        ]
        await message.edit_text(
            f"🚨 **Are you sure you want to delete `{account_details['email']}`?**",
            reply_markup=InlineKeyboardMarkup(keyboard)
        )
    elif data.startswith("qx_delete_do:"):
        account_doc_id = data.split(":")[1]
        account_details = await get_quotex_account_details(account_doc_id)
        if not account_details or account_details["user_id"] != user_id:
            await callback_query.answer("Error: Account not found.", show_alert=True)
            return
        deleted = await delete_quotex_account(account_doc_id)
        if deleted:
            await disconnect_quotex_client(account_doc_id)
            await message.edit_text(
                f"Account `{account_details['email']}` deleted.",
                reply_markup=InlineKeyboardMarkup([back_button("quotex_list")])
            )
    elif data == "admin_panel":
        if not await is_sudo_user(user_id):
            await callback_query.answer("⛔️ Access Denied", show_alert=True)
            return
        await message.edit_text("👑 **Admin Panel**", reply_markup=admin_panel_keyboard())
    elif data == "trade_dashboard":
        accounts = await get_user_quotex_accounts(user_id)
        if not accounts:
            await callback_query.message.edit_text(
                "📊 **Trading Dashboard**\n\nNo Quotex accounts added yet.",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("➕ Add Account Now", callback_data="quotex_add")],
                    back_button("main_menu")
                ])
            )
            return
        dashboard_text = "📊 **Trading Dashboard Overview**\n\n"
        keyboard_rows = []
        for acc in accounts:
            account_doc_id = str(acc['_id'])
            email = acc['email']
            settings = await get_or_create_trade_settings(account_doc_id)
            status_icon = "🟢 ON" if settings.get('service_status', False) else "🔴 OFF"
            dashboard_text += (
                f"👤 **Account:** `{email}`\n"
                f"   ┣ Status: **{status_icon}**\n"
                f"   ┣ Acct Mode: `{settings.get('account_mode', 'N/A')}`\n"
                f"   ┗ Trade Mode: `{settings.get('trade_mode', 'N/A')}`\n\n"
            )
            keyboard_rows.append([InlineKeyboardButton(f"⚙️ Manage {email}", callback_data=f"qx_manage:{account_doc_id}")])
        keyboard_rows.append([
            InlineKeyboardButton("🚀 Start All Trading", callback_data="trade_start_all"),
            InlineKeyboardButton("🛑 Stop All Trading", callback_data="trade_stop_all")
        ])
        keyboard_rows.append(back_button("main_menu"))
        await callback_query.message.edit_text(dashboard_text, reply_markup=InlineKeyboardMarkup(keyboard_rows))
    elif data in ("trade_start_all", "trade_stop_all"):
        action = "start" if data == "trade_start_all" else "stop"
        if action == "start" and not await is_premium_user(user_id):
            await message.edit_text("⛔️ Starting all trading requires Premium or Sudo.", reply_markup=InlineKeyboardMarkup([back_button("trade_dashboard")]))
            return
        accounts = await get_user_quotex_accounts(user_id)
        success_count = 0
        for acc in accounts:
            account_doc_id = str(acc['_id'])
            if action == "start":
                if await start_trading_task(user_id, account_doc_id):
                    success_count += 1
            else:
                if await stop_trading_task(account_doc_id):
                    success_count += 1
            await asyncio.sleep(0.1)
        await message.edit_text(
            f"✅ Action `{action.upper()}` completed. Affected accounts: **{success_count}**",
            reply_markup=InlineKeyboardMarkup([back_button("trade_dashboard")])
        )
    elif data == "admin_broadcast":
        if not await is_sudo_user(user_id):
            await callback_query.answer("⛔️ Access Denied", show_alert=True)
            return
        user_states[user_id] = "waiting_broadcast_message"
        await message.edit_text("Send/forward the message to broadcast.\nSend /cancel to abort.", reply_markup=InlineKeyboardMarkup([back_button("admin_panel")]))
    elif data == "admin_list_users":
        if not await is_sudo_user(user_id):
            await callback_query.answer("⛔️ Access Denied", show_alert=True)
            return
        all_users = await get_all_user_ids()
        sudo_users = await get_role_user_ids("is_sudo")
        premium_users = await get_role_user_ids("is_premium")
        text = (
            f"👥 **User List ({len(all_users)})**\n\n"
            f"👑 **Sudo ({len(sudo_users)}):** " + (", ".join(f"`{u}`" for u in sudo_users) or "None") + "\n"
            f"💎 **Premium ({len(premium_users)}):** " + (", ".join(f"`{u}`" for u in premium_users) or "None")
        )
        await message.edit_text(text, reply_markup=InlineKeyboardMarkup([back_button("admin_panel")]))
    elif data == "settings_main":
        user_info = await get_user(user_id) or {}
        role = "Owner" if user_id == OWNER_ID else "Sudo" if user_info.get("is_sudo") else "Premium" if user_info.get("is_premium") else "Regular"
        await callback_query.message.edit_text(
            f"⚙️ **Bot Settings**\n\nUser ID: `{user_id}`\nRole: **{role}**",
            reply_markup=InlineKeyboardMarkup([back_button("main_menu")])
        )
    elif data == "admin_manage_sudo":
        if user_id != OWNER_ID:
            await callback_query.answer("⛔️ Owner Only", show_alert=True)
            return
        await message.edit_text("⭐ Manage Sudo Users", reply_markup=manage_role_keyboard("Sudo"))
    elif data == "admin_manage_premium":
        if not await is_sudo_user(user_id):
            await callback_query.answer("⛔️ Access Denied", show_alert=True)
            return
        await message.edit_text("💎 Manage Premium Users", reply_markup=manage_role_keyboard("Premium"))
    elif data.startswith("admin_add_") or data.startswith("admin_remove_"):
        action = "add" if "add" in data else "remove"
        role = "sudo" if "sudo" in data else "premium"
        if role == "sudo" and user_id != OWNER_ID:
            await callback_query.answer("⛔️ Only Owner can modify Sudo.", show_alert=True)
            return
        if not await is_sudo_user(user_id):
            await callback_query.answer("⛔️ Sudo required.", show_alert=True)
            return
        user_states[user_id] = f"waiting_{action}_{role}_id"
        await message.reply_text(f"Enter **User ID** to {action} as {role.capitalize()}.\nSend /cancel to abort.", reply_markup=ForceReply(selective=True))
    elif data.startswith("admin_list_"):
        role = "sudo" if "sudo" in data else "premium"
        if not await is_sudo_user(user_id):
            await callback_query.answer("⛔️ Access Denied", show_alert=True)
            return
        user_ids = await get_role_user_ids(f"is_{role}")
        text = f"**{role.capitalize()} Users ({len(user_ids)})**\n\n" + ("\n".join(f"- `{u}`" for u in user_ids) if user_ids else "None")
        await message.edit_text(text, reply_markup=InlineKeyboardMarkup([back_button(f"admin_manage_{role}")]))


@Client.on_message(filters.private)
async def message_handler(client: Client, message: Message):
    global user_states, bot_instance, pending_pin_futures
    if not bot_instance:
        bot_instance = client

    user_id = message.from_user.id
    text = message.text

    if user_id in pending_pin_futures and text:
        fut = pending_pin_futures.get(user_id)
        if fut and not fut.done():
            fut.set_result(text.strip())
            try:
                await message.delete()
            except Exception:
                pass
            return

    if not text and not message.caption and user_states.get(user_id) == "waiting_broadcast_message":
        pass
    elif not text or text.startswith('/'):
        if text == "/cancel":
            if user_id in user_states:
                state = user_states.pop(user_id)
                await message.reply_text(f"Action ({state.split(':')[0]}) cancelled.", quote=True)
            else:
                await message.reply_text("Nothing to cancel.", quote=True)
        return

    state = user_states.get(user_id)

    if state == "waiting_qx_email":
        email = text.strip()
        if "@" in email and "." in email:
            user_states[user_id] = f"waiting_qx_password:{email}"
            await message.reply_text(f"Now reply with the **Password** for `{email}`.\nSend /cancel to abort.", reply_markup=ForceReply(selective=True))
        else:
            await message.reply_text("Invalid email format. Try again or send /cancel.", reply_markup=ForceReply(selective=True))

    elif state and state.startswith("waiting_qx_password:"):
        email = state.split(":", 1)[1]
        password = text.strip()
        if not password:
            await message.reply_text("Password cannot be empty. Try again or send /cancel.")
            return
        del user_states[user_id]
        await message.reply_text(f"Adding account `{email}` and attempting login...")
        temp_doc = {
            "user_id": user_id,
            "email": email.lower(),
            "password": password,
            "added_date": datetime.datetime.now(datetime.timezone.utc),
            "_temp_login": True
        }
        insert_result = None
        try:
            insert_result = await quotex_accounts_db.insert_one(temp_doc)
            account_doc_id = str(insert_result.inserted_id)
            qx_client, status_msg = await get_quotex_client(user_id, account_doc_id, interaction_type="login_attempt")
            if qx_client:
                await quotex_accounts_db.update_one({"_id": insert_result.inserted_id}, {"$unset": {"_temp_login": ""}})
                await message.reply_text(f"✅ Account `{email}` added and verified!", reply_markup=InlineKeyboardMarkup([back_button("quotex_list")]))
                await disconnect_quotex_client(account_doc_id)
            else:
                if "removed" not in status_msg:
                    await delete_quotex_account(account_doc_id)
                await message.reply_text(f"❌ Failed to add `{email}`: {status_msg}", reply_markup=InlineKeyboardMarkup([back_button("quotex_list")]))
        except Exception as e:
            logger.error(f"Error adding account {email}: {e}", exc_info=True)
            if insert_result and insert_result.inserted_id:
                await delete_quotex_account(str(insert_result.inserted_id))
            await message.reply_text(f"An error occurred: {e}", reply_markup=InlineKeyboardMarkup([back_button("quotex_list")]))

    elif state and state.startswith("waiting_asset_add:"):
        account_doc_id = state.split(":")[1]
        del user_states[user_id]
        try:
            parts = [p.strip() for p in text.split(',')]
            asset_name = parts[0]
            amount = int(parts[1]) if len(parts) > 1 else DEFAULT_TRADE_AMOUNT
            duration = int(parts[2]) if len(parts) > 2 else DEFAULT_TRADE_DURATION
            if not asset_name or amount <= 0 or duration <= 0:
                raise ValueError("Invalid asset name, amount, or duration.")
            settings = await get_or_create_trade_settings(account_doc_id)
            current_assets = settings.get("assets", [])
            if any(a['name'] == asset_name for a in current_assets):
                await message.reply_text(f"Asset `{asset_name}` already exists.", quote=True)
            else:
                current_assets.append({'name': asset_name, 'amount': amount, 'duration': duration})
                await update_trade_setting(account_doc_id, {"assets": current_assets})
                await message.reply_text(f"✅ Asset `{asset_name}` added!", quote=True)
            reloaded = await get_or_create_trade_settings(account_doc_id)
            await message.reply_text("Account menu:", reply_markup=account_management_keyboard(account_doc_id, reloaded))
        except Exception as e:
            await message.reply_text(f"Invalid format ({e}). Use `ASSET_NAME,Amount,Duration` or /cancel.", quote=True)
            user_states[user_id] = state

    elif state and state.startswith("waiting_candle_size:"):
        account_doc_id = state.split(":")[1]
        del user_states[user_id]
        try:
            new_size = int(text.strip())
            if new_size <= 0:
                raise ValueError("Candle size must be positive.")
            await update_trade_setting(account_doc_id, {"candle_size": new_size})
            reloaded = await get_or_create_trade_settings(account_doc_id)
            await message.reply_text(f"✅ Candle size updated to {new_size}s.", reply_markup=account_management_keyboard(account_doc_id, reloaded))
        except Exception:
            await message.reply_text("Enter a positive number for candle size or /cancel.", quote=True)
            user_states[user_id] = state

    elif state and (state.startswith("waiting_add_") or state.startswith("waiting_remove_")):
        parts = state.split("_")
        action, role = parts[1], parts[2]
        del user_states[user_id]
        try:
            target_user_id = int(text.strip())
            if target_user_id == OWNER_ID and role == "sudo" and action == "remove":
                await message.reply_text("Owner cannot be removed from Sudo.", quote=True)
                return
            await add_user_if_not_exists(target_user_id)
            new_status = (action == "add")
            success = await set_user_role(target_user_id, f"is_{role}", new_status)
            msg_txt = f"✅ {role.capitalize()} {'granted' if new_status else 'revoked'} for `{target_user_id}`." if success else "⚠️ Role update failed."
            await message.reply_text(msg_txt, reply_markup=manage_role_keyboard(role.capitalize()), quote=True)
        except Exception:
            await message.reply_text("Invalid User ID. Send a numeric ID or /cancel.", quote=True)
            user_states[user_id] = state

    elif state == "waiting_broadcast_message":
        if not await is_sudo_user(user_id):
            return
        del user_states[user_id]
        all_user_ids = await get_all_user_ids()
        success_count = 0
        fail_count = 0
        for target_user_id in all_user_ids:
            if target_user_id == user_id:
                continue
            try:
                await client.copy_message(chat_id=target_user_id, from_chat_id=user_id, message_id=message.id)
                success_count += 1
            except FloodWait as fw:
                await asyncio.sleep(fw.value + 1)
                try:
                    await client.copy_message(chat_id=target_user_id, from_chat_id=user_id, message_id=message.id)
                    success_count += 1
                except Exception:
                    fail_count += 1
            except Exception:
                fail_count += 1
            await asyncio.sleep(0.2)
        await message.reply_text(
            f"✅ Broadcast complete. Sent: {success_count}, Failed: {fail_count}",
            reply_markup=InlineKeyboardMarkup([back_button("admin_panel")]),
            quote=True
        )


active_trading_tasks: Dict[str, asyncio.Task] = {}


async def _get_candle_direction(qx_client: Quotex, asset_name: str, candle_size: int) -> Optional[str]:
    if not qx_client:
        return None
    try:
        candles = await qx_client.get_candles(asset_name, time.time(), 0, candle_size)
        if candles and isinstance(candles, list) and len(candles) > 0:
            target = candles[-1]
            if 'open' in target and 'close' in target:
                if target['close'] > target['open']:
                    return 'call'
                if target['close'] < target['open']:
                    return 'put'
                return 'doji'
    except Exception as e:
        logger.error(f"[{asset_name}] Error fetching candle data: {e}", exc_info=True)
    return None


async def _check_asset_open_and_get_name(qx_client: Quotex, asset_name_original: str) -> Optional[str]:
    try:
        checked_name, data = await qx_client.get_available_asset(asset_name_original, force_open=False)
        if checked_name and data and data[2]:
            return checked_name
        if not asset_name_original.endswith("_otc"):
            otc_asset = asset_name_original + "_otc"
            checked_name_otc, data_otc = await qx_client.get_available_asset(otc_asset, force_open=True)
            if checked_name_otc and data_otc:
                return checked_name_otc
    except Exception as e:
        logger.error(f"[{asset_name_original}] Error checking asset availability: {e}", exc_info=True)
    return None


async def run_trading_loop_for_account(user_id: int, account_doc_id: str):
    logger.info(f"[Trading Task {account_doc_id}]: Starting loop for User {user_id}")
    is_first_run = True

    while True:
        if account_doc_id not in active_trading_tasks:
            break
        try:
            settings = await get_or_create_trade_settings(account_doc_id)
            if not settings:
                break
            if not settings.get("service_status", False) and not is_first_run:
                await stop_trading_task(account_doc_id)
                break
            is_first_run = False

            assets_to_trade = settings.get("assets", [])
            trade_mode = settings.get("trade_mode", DEFAULT_TRADE_MODE)
            candle_size = settings.get("candle_size", DEFAULT_CANDLE_SIZE)
            martingale_state_db = settings.get("martingale_state", {})
            cooldown_until_db = settings.get("cooldown_until", 0.0)

            if time.time() < cooldown_until_db:
                await asyncio.sleep(5)
                continue

            if not assets_to_trade:
                await asyncio.sleep(60)
                continue

            qx_client, _ = await get_quotex_client(user_id, account_doc_id, "trading")
            if not qx_client:
                await asyncio.sleep(60)
                continue

            active_cooldown_until = cooldown_until_db
            active_martingale_state = martingale_state_db.copy()

            for asset_info in assets_to_trade:
                current_settings_check = await get_or_create_trade_settings(account_doc_id)
                if not current_settings_check.get("service_status", False) or account_doc_id not in active_trading_tasks:
                    await stop_trading_task(account_doc_id)
                    return

                if time.time() < active_cooldown_until:
                    break

                asset_name_original = asset_info.get('name')
                base_amount = asset_info.get('amount', DEFAULT_TRADE_AMOUNT)
                duration_or_timeframe_value = asset_info.get('duration', DEFAULT_TRADE_DURATION)
                if not asset_name_original:
                    continue

                asset_mtg = active_martingale_state.get(asset_name_original, {'current_amount': base_amount, 'consecutive_losses': 0})
                current_trade_amount = asset_mtg['current_amount']

                asset_name_open = await _check_asset_open_and_get_name(qx_client, asset_name_original)
                if not asset_name_open:
                    await asyncio.sleep(0.5)
                    continue

                if asset_name_open != asset_name_original and asset_name_original in active_martingale_state:
                    active_martingale_state[asset_name_open] = active_martingale_state.pop(asset_name_original)
                if asset_name_open not in active_martingale_state:
                    active_martingale_state[asset_name_open] = {'current_amount': base_amount, 'consecutive_losses': 0}
                asset_mtg = active_martingale_state[asset_name_open]

                direction = await _get_candle_direction(qx_client, asset_name_open, candle_size)
                if direction in (None, 'doji'):
                    await asyncio.sleep(0.5)
                    continue

                trade_placed_success = False
                try:
                    status, buy_info = await qx_client.buy(current_trade_amount, asset_name_open, direction, duration_or_timeframe_value, trade_mode)
                    if status:
                        trade_id = buy_info.get('id', 'N/A')
                        await asyncio.sleep(duration_or_timeframe_value + 2)
                        win_result = await qx_client.check_win(buy_info["id"])
                        profit_or_loss_amount = qx_client.get_profit()
                        trade_placed_success = True

                        if win_result:
                            if bot_instance:
                                await bot_instance.send_message(user_id, f"✅ Trade Result: WIN! Profit: {profit_or_loss_amount:.2f}")
                            asset_mtg['current_amount'] = base_amount
                            asset_mtg['consecutive_losses'] = 0
                        else:
                            if profit_or_loss_amount == 0:
                                if bot_instance:
                                    await bot_instance.send_message(user_id, "⚠️ Trade Result: TIE/DOJI.")
                            else:
                                if bot_instance:
                                    await bot_instance.send_message(user_id, f"❌ Trade Result: LOSS! Lost: {abs(profit_or_loss_amount):.2f}")
                                asset_mtg['consecutive_losses'] += 1
                                asset_mtg['current_amount'] = round(asset_mtg['current_amount'] * MARTINGALE_MULTIPLIER, 2)
                                if asset_mtg['consecutive_losses'] >= MAX_CONSECUTIVE_LOSSES:
                                    active_cooldown_until = time.time() + (COOLDOWN_MINUTES * 60)
                                    asset_mtg['current_amount'] = base_amount
                                    asset_mtg['consecutive_losses'] = 0
                    else:
                        err_str = str(buy_info)
                        if "not_money" in err_str or "Insufficient balance" in err_str:
                            await update_trade_setting(account_doc_id, {"service_status": False})
                            await stop_trading_task(account_doc_id)
                            return
                except Exception as trade_exec_error:
                    logger.error(f"[{asset_name_open}] Trade error: {trade_exec_error}", exc_info=True)

                active_martingale_state[asset_name_open] = asset_mtg
                state_update_payload = {}
                if active_martingale_state != martingale_state_db:
                    state_update_payload["martingale_state"] = active_martingale_state
                if active_cooldown_until > cooldown_until_db:
                    state_update_payload["cooldown_until"] = active_cooldown_until
                if state_update_payload:
                    await update_trade_setting(account_doc_id, state_update_payload)
                    martingale_state_db = active_martingale_state.copy()
                    cooldown_until_db = active_cooldown_until

                if trade_placed_success and trade_mode == "TIMER":
                    now_dt = datetime.datetime.now()
                    wait_seconds = max(0, 60 - now_dt.second - (now_dt.microsecond / 1_000_000))
                    if wait_seconds > 0.2:
                        await asyncio.sleep(wait_seconds)
                await asyncio.sleep(1)

            if time.time() >= active_cooldown_until:
                await asyncio.sleep(5)
        except asyncio.CancelledError:
            try:
                await disconnect_quotex_client(account_doc_id)
            except Exception as cleanup_error:
                logger.error(f"Error during cleanup: {cleanup_error}", exc_info=True)
            break
        except Exception as e:
            logger.error(f"Unexpected error in trading loop: {e}", exc_info=True)
            await disconnect_quotex_client(account_doc_id)
            await asyncio.sleep(60)

    await disconnect_quotex_client(account_doc_id)
    active_trading_tasks.pop(account_doc_id, None)


async def start_trading_task(user_id: int, account_doc_id: str):
    global active_trading_tasks
    if not await is_premium_user(user_id):
        return False
    if account_doc_id in active_trading_tasks:
        task = active_trading_tasks[account_doc_id]
        if task and not task.done():
            return True
        del active_trading_tasks[account_doc_id]
    settings = await get_or_create_trade_settings(account_doc_id)
    if not settings.get("assets"):
        await update_trade_setting(account_doc_id, {"service_status": False})
        return False
    await update_trade_setting(account_doc_id, {"service_status": True})
    task = asyncio.create_task(run_trading_loop_for_account(user_id, account_doc_id))
    active_trading_tasks[account_doc_id] = task
    return True


async def stop_trading_task(account_doc_id: str):
    global active_trading_tasks
    was_running = False
    if account_doc_id in active_trading_tasks:
        task = active_trading_tasks[account_doc_id]
        if task and not task.done():
            task.cancel()
            was_running = True
            try:
                await asyncio.wait_for(task, timeout=5.0)
            except Exception:
                pass
        active_trading_tasks.pop(account_doc_id, None)
    await update_trade_setting(account_doc_id, {"service_status": False})
    await disconnect_quotex_client(account_doc_id)
    return was_running


async def resume_active_trading_tasks():
    active_settings_cursor = trade_settings_db.find({"service_status": True})
    async for settings in active_settings_cursor:
        account_doc_id = str(settings['account_doc_id'])
        account_info = await get_quotex_account_details(account_doc_id)
        if account_info:
            await start_trading_task(account_info['user_id'], account_doc_id)


async def run_bot():
    global bot_instance, main_event_loop
    await setup_database()
    app = Client("QuotexBot", api_id=API_ID, api_hash=API_HASH, bot_token=BOT_TOKEN)
    from pyrogram.handlers import MessageHandler, CallbackQueryHandler
    app.add_handler(MessageHandler(start_command, filters.command("start") & filters.private))
    app.add_handler(MessageHandler(help_command, filters.command("help") & filters.private))
    app.add_handler(MessageHandler(broadcast_command_handler, filters.command("broadcast") & filters.private))
    app.add_handler(CallbackQueryHandler(callback_query_handler))
    app.add_handler(MessageHandler(message_handler, filters.private))

    try:
        await app.start()
        bot_instance = app
        main_event_loop = asyncio.get_running_loop()
        bot_info = await app.get_me()
        logger.info(f"Bot started as @{bot_info.username} (ID: {bot_info.id})")
        await resume_active_trading_tasks()
        await asyncio.Event().wait()
    finally:
        if app.is_connected:
            await asyncio.gather(*(stop_trading_task(doc_id) for doc_id in list(active_trading_tasks.keys())))
            await app.stop()


if __name__ == "__main__":
    print("Starting Quotex Trading Bot...")
    try:
        asyncio.run(run_bot())
    except RuntimeError as e:
        if "Event loop is closed" not in str(e):
            raise e
