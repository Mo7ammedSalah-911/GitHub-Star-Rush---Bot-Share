#!/usr/bin/env python3
"""Send hand-built, schema-safe events directly to Kafka."""

import argparse
import json
import os
import re
import sys
import textwrap
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
CARD_WIDTH = 70
CONTENT_WIDTH = CARD_WIDTH - 4
ANSI_RESET = "\033[0m"
ANSI_BOLD_CYAN = "\033[1;36m"
ANSI_GREEN = "\033[32m"
ANSI_RED = "\033[31m"
ANSI_YELLOW = "\033[33m"
ANSI_MAGENTA = "\033[35m"
ANSI_DIM = "\033[2m"
ANSI_WHITE = "\033[37m"
ANSI_BOLD = "\033[1m"
PALETTE = {
    "cyan": ANSI_BOLD_CYAN,
    "green": ANSI_GREEN,
    "red": ANSI_RED,
    "yellow": ANSI_YELLOW,
    "magenta": ANSI_MAGENTA,
    "dim": ANSI_DIM,
    "white": ANSI_WHITE,
    "bold": ANSI_BOLD,
}
ANSI_PATTERN = re.compile(r"\x1b\[[0-9;]*m")
COLOR_ENABLED = sys.stdout.isatty() and "NO_COLOR" not in os.environ


# Strip ANSI color codes before measuring or wrapping visible text.
def strip_ansi(text):
    return ANSI_PATTERN.sub("", str(text))


# Return the terminal color-wrapped version of text.
def paint(text, color_name, bold=False):
    if not COLOR_ENABLED:
        return str(text)
    prefix = PALETTE[color_name]
    if bold and color_name != "cyan":
        prefix = ANSI_BOLD + prefix
    return prefix + str(text) + ANSI_RESET


# Wrap plain text without breaking words.
def wrap_plain(text, width):
    lines = textwrap.wrap(
        str(text),
        width=width,
        break_long_words=True,
        break_on_hyphens=False,
    )
    return lines or [""]


# Wrap ANSI-colored text while measuring only printable characters.
def wrap_ansi(text, width):
    tokens = re.findall(r"\x1b\[[0-9;]*m|.", str(text))
    lines = []
    current = ""
    visible = 0
    active = ""
    for token in tokens:
        if token.startswith("\x1b["):
            current += token
            if token.endswith("0m"):
                active = ""
            else:
                active += token
            continue
        if visible >= width:
            lines.append(current + (ANSI_RESET if active else ""))
            current = active
            visible = 0
        current += token
        visible += 1
    lines.append(current + (ANSI_RESET if active else ""))
    return lines


# Pad a card row to the shared visible width.
def card_line(text):
    visible = strip_ansi(text)
    if len(visible) > CONTENT_WIDTH:
        text = text[:CONTENT_WIDTH]
        visible = strip_ansi(text)
    return "│ " + text + (" " * (CONTENT_WIDTH - len(visible))) + " │"


# Build one consistently sized question card.
def render_card(
    step,
    title,
    explanation,
    expected,
    examples,
    default,
    total=6,
    quick_picks=None,
    extra_lines=None,
    prompt=True,
):
    header = f"Step {step}/{total}  |  {title}" if step else title
    edge = "─" * (CARD_WIDTH - 2)
    lines = ["┌" + edge + "┐", card_line(paint(header, "cyan", bold=True))]
    lines.append("├" + edge + "┤")
    for text in wrap_plain(explanation, CONTENT_WIDTH):
        lines.append(card_line(paint(text, "white")))
    lines.append(card_line(""))
    for text in wrap_plain("Format   : " + expected, CONTENT_WIDTH):
        lines.append(card_line(paint(text, "green")))
    for text in wrap_plain("Examples : " + examples, CONTENT_WIDTH):
        lines.append(card_line(paint(text, "dim")))
    for text in extra_lines or []:
        for wrapped in wrap_ansi(text, CONTENT_WIDTH):
            lines.append(card_line(wrapped))
    default_text = "Default  : [default: " + default + "]"
    if prompt:
        default_text += " (press Enter to accept)"
    for text in wrap_plain(default_text, CONTENT_WIDTH):
        lines.append(card_line(paint(text, "yellow")))
    for option in quick_picks or []:
        for text in wrap_ansi(option, CONTENT_WIDTH):
            lines.append(card_line(text))
    lines.append("└" + edge + "┘")
    if prompt:
        prompt_line = paint("  > ", "yellow", bold=True)
        lines.append(
            prompt_line
            + (" " * (CARD_WIDTH - len(strip_ansi(prompt_line))))
        )
    return lines


# Print a colored double-line box with aligned borders.
def print_box(title, body, color_name="cyan"):
    plain_lines = []
    for line in body:
        plain_lines.extend(wrap_ansi(line, 72))
    width = max([len(title)] + [len(strip_ansi(line)) for line in plain_lines]) + 4
    width = max(width, 54)
    print(paint("╔" + "═" * width + "╗", color_name, bold=True))
    title_line = paint(title.center(width), color_name, bold=True)
    print("║" + title_line + "║")
    print(paint("╠" + "═" * width + "╣", color_name))
    for line in plain_lines:
        visible = len(strip_ansi(line))
        print("║ " + line + (" " * (width - visible - 2)) + " ║")
    print(paint("╚" + "═" * width + "╝", color_name, bold=True))


# Show the title and the second-terminal hint.
def print_banner():
    print_box(
        "GITHUB STAR RUSH  |  HAND INPUT",
        [
            paint(
                "GitHub API  ->  NiFi  ->  Kafka  ->  Spark  ->  Superset",
                "green",
            ),
            "Direct events go to Kafka; the live NiFi flow keeps running.",
        ],
    )
    print_box(
        "LIVE SPARK TABLES",
        ["Open a 2nd terminal and run: docker compose logs -f --tail=0 spark"],
        "yellow",
    )


# Return a UTC timestamp in the exact accepted format.
def current_utc():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# Read only the project settings needed by this command.
def load_settings():
    values = {}
    env_path = ROOT / ".env"
    if env_path.exists():
        for raw_line in env_path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            values[key.strip()] = value.strip()
    allowlist = os.getenv(
        "EVENT_ALLOWLIST",
        values.get(
            "EVENT_ALLOWLIST",
            "WatchEvent,PushEvent,PullRequestEvent,IssuesEvent,IssueCommentEvent,"
            "ForkEvent,CreateEvent,PullRequestReviewEvent",
        ),
    )
    allowed = [item.strip() for item in allowlist.split(",") if item.strip()]
    if "WatchEvent" in allowed:
        allowed.remove("WatchEvent")
    allowed.insert(0, "WatchEvent")
    return {
        "bootstrap": os.getenv("KAFKA_BOOTSTRAP", "kafka:29092"),
        "kept_topic": os.getenv(
            "KAFKA_TOPIC", values.get("KAFKA_TOPIC", "github-stars")
        ),
        "dropped_topic": os.getenv(
            "KAFKA_DROPPED_TOPIC",
            values.get("KAFKA_DROPPED_TOPIC", "github-dropped"),
        ),
        "allowed_types": allowed,
    }


# Check whether a repository name has owner/name form.
def validate_repo(value):
    if not re.fullmatch(r"[\w.-]+/[\w.-]+", value):
        return "repository must contain one owner/name pair"
    return None


# Check an event id for whitespace, separators, controls, and session duplicates.
def validate_event_id(value, sent_ids=None):
    if not value:
        return "event id cannot be empty"
    if any(not char.isprintable() or char.isspace() for char in value):
        return "event id cannot contain spaces or control characters"
    if "|" in value:
        return "event id cannot contain the Kafka key separator |"
    if sent_ids and value in sent_ids:
        return "event id was already sent in this session"
    return None


# Check a timestamp against the required UTC format and real calendar date.
def validate_time(value):
    try:
        parsed = datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ")
    except ValueError:
        return "time must be a real UTC date in the required format"
    if parsed.strftime("%Y-%m-%dT%H:%M:%SZ") != value:
        return "time must use the exact UTC format"
    return None


# Check a date-only UTC input against the real calendar.
def validate_date(value):
    try:
        parsed = datetime.strptime(value, "%Y-%m-%d")
    except ValueError:
        return "date must be a real UTC date in yyyy-MM-dd format"
    if parsed.strftime("%Y-%m-%d") != value:
        return "date must use the exact yyyy-MM-dd format"
    return None


# Add the current UTC clock to a validated date for Spark's timestamp schema.
def timestamp_for_date(date_value, now=None):
    current_time = now or current_utc()
    return date_value + "T" + current_time.split("T", 1)[1]


# Derive the star flag from the event type.
def derive_is_star(event_type):
    return event_type == "WatchEvent"


# Build the exact kept-event fields expected by Spark.
def build_kept_message(event_id, event_type, repo, is_bot, created_at):
    return {
        "event_id": event_id,
        "event_type": event_type,
        "repo": repo,
        "is_bot": bool(is_bot),
        "is_star": derive_is_star(event_type),
        "created_at": created_at,
    }


# Build the exact dropped-event fields expected by Spark.
def build_dropped_message(event_id, event_type, reason, created_at):
    return {
        "event_id": event_id,
        "event_type": event_type,
        "reason": reason,
        "created_at": created_at,
    }


# Generate a new event id that has not been used in this session.
def new_event_id(sent_ids):
    while True:
        value = "hand-" + datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
        value += "-" + uuid.uuid4().hex[:8]
        if validate_event_id(value, sent_ids) is None:
            return value


# Parse the topic selection into its configured topic name.
def parse_topic(value, settings):
    if value == "1":
        return settings["kept_topic"]
    if value == "2":
        return settings["dropped_topic"]
    return None


# Convert a kept event type menu entry into an allowed type.
def parse_kept_type(value, allowed_types):
    if value.isdigit():
        index = int(value) - 1
        if 0 <= index < len(allowed_types):
            return allowed_types[index]
        return None
    for event_type in allowed_types:
        if value == event_type:
            return event_type
    return None


# Check free-text event types for non-empty printable content.
def validate_free_event_type(value):
    if not value:
        return "event type cannot be empty"
    if len(value) > 100 or any(not char.isprintable() for char in value):
        return "event type must be printable text of at most 100 characters"
    return None


# Render a numbered event type option with the star type clearly marked.
def event_type_options(allowed_types):
    options = []
    for index, event_type in enumerate(allowed_types, start=1):
        line = "  " + paint(f"{index}) ", "green", bold=True)
        line += paint(event_type, "green")
        if event_type == "WatchEvent":
            line += paint("  = star", "yellow", bold=True)
        options.append(line)
    return options


# Render repository quick picks from this session or the defaults.
def repo_options(repositories):
    choices = repositories[-5:] or ["demo-org/rocket-ui", "demo/rocket"]
    return [
        paint("  " + str(index) + ") " + repo, "dim")
        for index, repo in enumerate(choices, start=1)
    ]


# Ask once, repeating only the prompt after an invalid value.
def ask_field(card, expected, validator, default=None, stale_warning=False):
    print("\n".join(card[:-1] if card and strip_ansi(card[-1]).strip() == ">" else card))
    while True:
        raw = input(paint("  > ", "yellow", bold=True)).strip()
        value = default if raw == "" and default is not None else raw
        normalized, error = validator(value)
        if error:
            print(
                paint(
                    "x Invalid: " + error + ". Expected: " + expected,
                    "red",
                )
            )
            continue
        if stale_warning and is_older_than_watermark(normalized):
            print(
                paint(
                    "Warning: this is over 8 minutes old; Spark's 10-minute "
                    "watermark may ignore it.",
                    "yellow",
                )
            )
        return normalized


# Tell the user when a valid timestamp is old enough to risk watermarking.
def is_older_than_watermark(value):
    parsed = datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(
        tzinfo=timezone.utc
    )
    return datetime.now(timezone.utc) - parsed > timedelta(minutes=8)


# Create the field card and collect one validated value.
def collect_field(
    step,
    title,
    explanation,
    expected,
    examples,
    default,
    validator,
    total=6,
    quick_picks=None,
    stale_warning=False,
):
    card = render_card(
        step,
        title,
        explanation,
        expected,
        examples,
        default,
        total=total,
        quick_picks=quick_picks,
    )
    return ask_field(
        card,
        expected,
        validator,
        default=default,
        stale_warning=stale_warning,
    )


# Ask which Kafka topic receives this event.
def choose_topic(settings):
    options = [
        paint("  1) " + settings["kept_topic"], "green", bold=True)
        + paint(" (kept event) - Spark counts allowed activity.", "white"),
        paint("  2) " + settings["dropped_topic"], "red", bold=True)
        + paint(" (dropped record) - Spark counts its reason.", "white"),
    ]
    card = render_card(
        None,
        "Which topic?",
        "Choose the stream for this one event.",
        "1 or 2",
        settings["kept_topic"] + "   " + settings["dropped_topic"],
        settings["kept_topic"],
        quick_picks=options,
    )

    # Validate the selected topic number.
    def topic_validator(value):
        topic = parse_topic(value, settings)
        if topic is None:
            return None, "choose 1 or 2"
        return topic, None

    return ask_field(
        card,
        "1 or 2",
        topic_validator,
        default="1",
    )


# Ask for a unique event id, generating one when the user presses Enter.
def ask_event_id(step, total, used_ids):
    default = new_event_id(used_ids)

    # Reject event IDs that are empty, malformed, or already used.
    def validator(value):
        error = validate_event_id(value, used_ids)
        return value, error

    card = render_card(
        step,
        "event_id",
        "Unique id of the event. It is also the Kafka key. Sending the same id "
        "twice counts twice, because this path skips NiFi's duplicate check.",
        "text without spaces",
        "hand-1765731500-a1b2   evt-001",
        "auto unique id",
        total=total,
    )
    return ask_field(
        card,
        "text without spaces",
        validator,
        default=default,
    )


# Ask for an allowed GitHub event type for the kept topic.
def ask_kept_event_type(step, total, allowed_types):
    # Convert a number or exact event name into a configured allowed type.
    def validator(value):
        selected = parse_kept_type(value, allowed_types)
        if selected is None:
            return None, "choose a menu number or an allowed event type"
        return selected, None

    return collect_field(
        step,
        "event_type",
        "What happened on GitHub. WatchEvent = a star.",
        "pick a number or type a name",
        "WatchEvent = star   PushEvent   IssuesEvent",
        "WatchEvent",
        validator,
        total=total,
        quick_picks=event_type_options(allowed_types),
    )


# Ask for a free-text event type for a dropped record.
def ask_dropped_event_type(step, total):
    return collect_field(
        step,
        "event_type",
        "The event type recorded with this dropped record.",
        "free text (printable, up to 100 characters)",
        "MemberEvent   WatchEvent   PushEvent",
        "MemberEvent",
        lambda value: (value, validate_free_event_type(value)),
        total=total,
    )


# Ask for a repository and offer session repositories as quick picks.
def ask_repo(step, total, repositories):
    return collect_field(
        step,
        "repo",
        "The repository that received the event. Spark counts stars and activity per repository.",
        "owner/name",
        "facebook/react   torvalds/linux",
        "demo-org/rocket-ui",
        lambda value: (value, validate_repo(value)),
        total=total,
        quick_picks=repo_options(repositories),
    )


# Ask whether the actor flag should mark this event as a bot.
def ask_is_bot(step, total):
    # Convert yes/no input into a JSON boolean.
    def validator(value):
        lowered = value.lower()
        if lowered in ("y", "yes"):
            return True, None
        if lowered in ("n", "no"):
            return False, None
        return None, "enter y or n"

    return collect_field(
        step,
        "is_bot",
        "Is the actor a bot account? Real GitHub bots have a login ending in "
        "[bot]. We never ask for or send the login (privacy rule of this "
        "project); only this true/false flag is sent.",
        "y / n",
        "y = dependabot[bot]   n = a normal user",
        "n",
        validator,
        total=total,
    )


# Show the derived star flag without asking the user to enter it.
def show_star_info(event_type):
    value = str(derive_is_star(event_type)).lower()
    message = "Calculated automatically: is_star = " + value
    message += " because event_type is WatchEvent" if value == "true" else (
        " because event_type is not WatchEvent"
    )
    print(
        "\n".join(
            render_card(
                5,
                "is_star",
                message,
                "calculated boolean",
                "true for WatchEvent   false otherwise",
                value,
                prompt=False,
            )
        )
    )


# Ask for a UTC date, add the current UTC time, and check its watermark age.
def ask_created_at(step, total):
    now = current_utc()
    today = now.split("T", 1)[0]
    examples = "2026-12-14   current UTC date: " + today

    # Validate the typed date and add the current UTC time for the schema.
    def validator(value):
        error = validate_date(value)
        if error:
            return None, error
        return timestamp_for_date(value), None

    return collect_field(
        step,
        "created_at",
        "When the event happened (UTC). Spark uses it as the event time for windows. "
        "The current UTC time is added automatically.",
        "yyyy-MM-dd",
        examples,
        today,
        validator,
        total=total,
        stale_warning=True,
    )


# Construct a draft event by asking for its topic-specific fields.
def collect_event(topic, settings, used_ids, repositories):
    if topic == settings["kept_topic"]:
        event_id = ask_event_id(1, 6, used_ids)
        event_type = ask_kept_event_type(2, 6, settings["allowed_types"])
        repo = ask_repo(3, 6, repositories)
        is_bot = ask_is_bot(4, 6)
        show_star_info(event_type)
        created_at = ask_created_at(6, 6)
        message = build_kept_message(
            event_id, event_type, repo, is_bot, created_at
        )
    else:
        event_id = ask_event_id(1, 4, used_ids)
        event_type = ask_dropped_event_type(2, 4)
        reason = ask_reason(3, 4)
        created_at = ask_created_at(4, 4)
        message = build_dropped_message(
            event_id, event_type, reason, created_at
        )
    return topic, message


# Ask for one of the two allowed dropped-record reasons.
def ask_reason(step, total):
    choices = {
        "1": "duplicate",
        "2": "not_relevant",
        "duplicate": "duplicate",
        "not_relevant": "not_relevant",
    }
    options = [
        paint("  1) duplicate", "yellow"),
        paint("     Same event id was already seen by NiFi.", "dim"),
        paint("  2) not_relevant", "yellow"),
        paint("     Event type or repository did not pass NiFi's rules.", "dim"),
    ]

    # Convert the displayed number or reason name into its schema value.
    def validator(value):
        reason = choices.get(value.lower())
        if reason is None:
            return None, "choose 1 (duplicate) or 2 (not_relevant)"
        return reason, None

    return collect_field(
        step,
        "reason",
        "Why the record is in the dropped topic.",
        "pick 1 or 2",
        "duplicate   not_relevant",
        "not_relevant",
        validator,
        total=total,
        quick_picks=options,
    )


# Color JSON keys, string values, and boolean values for the review.
def colored_json_lines(message):
    lines = []
    for raw_line in json.dumps(message, indent=2, ensure_ascii=False).splitlines():
        match = re.match(r'^(\s*)"([^"]+)":\s*(.*?)(,?)$', raw_line)
        if not match:
            lines.append(paint(raw_line, "white"))
            continue
        indent, key, value, comma = match.groups()
        value_color = "magenta" if value in ("true", "false") else "green"
        line = indent + paint('"' + key + '"', "cyan") + paint(": ", "white")
        line += paint(value, value_color)
        line += paint(comma, "white")
        lines.append(line)
    return lines


# Describe the Spark effect of a draft without including actor identity.
def spark_effect(topic, message, settings):
    if topic == settings["kept_topic"]:
        actor = "bot" if message["is_bot"] else "human"
        if message["is_star"]:
            return "+1 star for " + message["repo"] + ", counted as " + actor
        return (
            message["event_type"]
            + " activity for "
            + message["repo"]
            + ", counted as "
            + actor
            + " (not a star)"
        )
    return "One dropped record with reason " + message["reason"] + "."


# Display the review JSON and its send/edit/cancel choices.
def show_review(topic, message, settings):
    explanation = "Final JSON message for " + topic + "."
    effect = spark_effect(topic, message, settings)
    print(
        "\n".join(
            render_card(
                None,
                "Review",
                explanation + " Spark effect: " + effect,
                "exact topic schema; booleans are JSON booleans",
                "event_id is also the Kafka key",
                "send, edit a field, or cancel",
                extra_lines=colored_json_lines(message),
            )
        )
    )
    choices = [
        paint("  y = send", "green", bold=True),
        paint("  e = edit a field", "yellow", bold=True),
        paint("  c = cancel", "red", bold=True),
    ]
    card = render_card(
        None,
        "Send it?",
        "Choose what to do with this reviewed message.",
        "y / e / c",
        "send   edit a field   cancel",
        "c",
        quick_picks=choices,
    )

    # Accept only send, edit, or cancel.
    def validator(value):
        lowered = value.lower()
        if lowered in ("y", "e", "c"):
            return lowered, None
        return None, "choose y, e, or c"

    return ask_field(card, "y / e / c", validator, default="c")


# Let the user replace one field without rebuilding the event.
def edit_event(topic, message, settings, used_ids, repositories):
    if topic == settings["kept_topic"]:
        choices = [
            "1) event_id",
            "2) event_type",
            "3) repo",
            "4) is_bot",
            "5) created_at",
            "0) return to review",
        ]
    else:
        choices = [
            "1) event_id",
            "2) event_type",
            "3) reason",
            "4) created_at",
            "0) return to review",
        ]
    card = render_card(
        None,
        "Edit a field",
        "Choose one field to ask again.",
        "field number",
        "0 returns to the review",
        "0",
        quick_picks=[paint(item, "yellow") for item in choices],
    )

    # Accept a displayed field number.
    def validator(value):
        allowed = {str(index) for index in range(len(choices))}
        if value not in allowed:
            return None, "choose one of the displayed field numbers"
        return value, None

    selected = ask_field(card, "field number", validator, default="0")
    if selected == "0":
        return
    if topic == settings["kept_topic"]:
        handlers = {
            "1": lambda: ask_event_id(1, 6, used_ids),
            "2": lambda: ask_kept_event_type(
                2, 6, settings["allowed_types"]
            ),
            "3": lambda: ask_repo(3, 6, repositories),
            "4": lambda: ask_is_bot(4, 6),
            "5": lambda: ask_created_at(6, 6),
        }
        fields = ["event_id", "event_type", "repo", "is_bot", "created_at"]
        field = fields[int(selected) - 1]
        message[field] = handlers[selected]()
        if field == "event_type":
            message["is_star"] = derive_is_star(message["event_type"])
        if field == "repo":
            return
        if field == "event_id":
            return
        if field == "is_bot":
            return
        if field == "created_at":
            return
        show_star_info(message["event_type"])
        return
    handlers = {
        "1": lambda: ask_event_id(1, 4, used_ids),
        "2": lambda: ask_dropped_event_type(2, 4),
        "3": lambda: ask_reason(3, 4),
        "4": lambda: ask_created_at(4, 4),
    }
    fields = ["event_id", "event_type", "reason", "created_at"]
    field = fields[int(selected) - 1]
    message[field] = handlers[selected]()


# Check that Kafka and both configured topics are available before sending.
def check_kafka_ready(settings):
    try:
        from kafka import KafkaAdminClient
        from kafka.errors import KafkaError
    except ImportError:
        return "Kafka client is missing. Run this tool with the Docker tools profile."

    client = None
    try:
        client = KafkaAdminClient(
            bootstrap_servers=settings["bootstrap"],
            request_timeout_ms=5000,
            api_version_auto_timeout_ms=5000,
        )
        available = set(client.list_topics())
    except (KafkaError, OSError, TimeoutError) as error:
        return f"Could not connect to Kafka at {settings['bootstrap']}: {error}"
    finally:
        if client is not None:
            client.close()

    missing = [
        topic
        for topic in (settings["kept_topic"], settings["dropped_topic"])
        if topic not in available
    ]
    if missing:
        return "Required topic(s) are missing: " + ", ".join(missing) + "."
    return None


# Print an actionable Kafka readiness error and stop sending.
def show_readiness_error(message):
    print_box(
        "KAFKA NOT READY",
        [
            paint(message, "red", bold=True),
            "Start Kafka and create both topics with:",
            "docker compose up -d kafka kafka-init",
        ],
        "red",
    )


def send_to_kafka(topic, message, bootstrap_servers):
    try:
        from kafka import KafkaProducer
        from kafka.errors import KafkaError
    except ImportError:
        print_box(
            "SEND FAILED",
            ["Kafka client is missing. Run this tool with the Docker tools profile."],
            "red",
        )
        return False

    producer = None
    payload = json.dumps(message, separators=(",", ":"), ensure_ascii=False)
    try:
        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            key_serializer=lambda value: value.encode("utf-8"),
            value_serializer=lambda value: value.encode("utf-8"),
            request_timeout_ms=10000,
            max_block_ms=10000,
        )
        producer.send(
            topic,
            key=message["event_id"],
            value=payload,
        ).get(timeout=15)
    except (KafkaError, OSError, TimeoutError) as error:
        print_box(
            "SEND FAILED",
            [
                paint(f"Kafka did not accept the event: {error}", "red"),
                "Check docker compose logs kafka and retry.",
            ],
            "red",
        )
        return False
    finally:
        if producer is not None:
            producer.close(timeout=5)
    return True


# Read Kafka end offsets and return the total number of topic messages.
def topic_message_count(topic, bootstrap_servers):
    try:
        from kafka import KafkaConsumer, TopicPartition
        from kafka.errors import KafkaError
    except ImportError:
        return None

    consumer = None
    try:
        consumer = KafkaConsumer(
            bootstrap_servers=bootstrap_servers,
            group_id=None,
            enable_auto_commit=False,
            request_timeout_ms=5000,
            api_version_auto_timeout_ms=5000,
        )
        partitions = consumer.partitions_for_topic(topic)
        if not partitions:
            return 0
        topic_partitions = [
            TopicPartition(topic, partition) for partition in partitions
        ]
        offsets = consumer.end_offsets(topic_partitions)
        return sum(offsets[partition] for partition in topic_partitions)
    except (KafkaError, OSError, TimeoutError):
        return None
    finally:
        if consumer is not None:
            consumer.close()


# Send an event, record the session counts, and display the new topic offset.
def send_event(topic, message, sent_events, used_ids, repositories, settings):
    if validate_event_id(message["event_id"], used_ids):
        print_box(
            "SEND FAILED",
            [paint("This event id was already used in this session.", "red")],
            "red",
        )
        return False
    if not send_to_kafka(topic, message, settings["bootstrap"]):
        return False
    used_ids.add(message["event_id"])
    sent_events.append((topic, dict(message)))
    if topic == settings["kept_topic"]:
        if message["repo"] not in repositories:
            repositories.append(message["repo"])
    print_box(
        "EVENT SENT",
        [
            paint("Topic: " + topic, "green", bold=True),
            paint("Kafka key: " + message["event_id"], "yellow"),
            "JSON:",
            *colored_json_lines(message),
        ],
        "green",
    )
    count = topic_message_count(topic, settings["bootstrap"])
    if count is None:
        print(paint("Message was sent, but Kafka end offsets could not be read.", "red"))
    else:
        print(paint("messages in topic: " + str(count), "green", bold=True))
    return True


# Read one edit/review cycle and send only after explicit confirmation.
def review_and_send(
    topic, message, settings, sent_events, used_ids, repositories
):
    while True:
        choice = show_review(topic, message, settings)
        if choice == "c":
            print(paint("Cancelled; nothing was sent.", "yellow"))
            return False, message
        if choice == "e":
            edit_event(topic, message, settings, used_ids, repositories)
            continue
        return (
            send_event(
                topic,
                message,
                sent_events,
                used_ids,
                repositories,
                settings,
            ),
            message,
        )


# Format one summary table row with a fixed-width visible border.
def summary_row(left, right, left_width, right_width):
    left_padding = left_width - len(strip_ansi(left))
    right_padding = right_width - len(strip_ansi(right))
    return (
        "│ "
        + left
        + (" " * left_padding)
        + " │ "
        + right
        + (" " * right_padding)
        + " │"
    )


# Print the session totals and the follow-up commands.
def print_summary(sent_events, settings):
    topic_counts = {
        settings["kept_topic"]: 0,
        settings["dropped_topic"]: 0,
    }
    event_counts = {}
    repos = []
    stars = 0
    bots = 0
    kept = 0
    for topic, message in sent_events:
        topic_counts[topic] = topic_counts.get(topic, 0) + 1
        event_counts[message["event_type"]] = (
            event_counts.get(message["event_type"], 0) + 1
        )
        if topic == settings["kept_topic"]:
            kept += 1
            stars += int(message["is_star"])
            bots += int(message["is_bot"])
            if message["repo"] not in repos:
                repos.append(message["repo"])
    rows = []
    rows.extend(
        ("topic " + topic, str(count))
        for topic, count in topic_counts.items()
    )
    rows.extend(
        ("event_type " + event_type, str(count))
        for event_type, count in sorted(event_counts.items())
    )
    rows.extend(
        [
            ("stars", str(stars)),
            ("bot events", str(bots)),
            ("bot share %", f"{(bots * 100 / kept) if kept else 0:.1f}"),
            ("repos used", ", ".join(repos) if repos else "(none)"),
        ]
    )
    left_width = max([12] + [len(left) for left, _ in rows])
    right_width = max(
        [len("COUNT / VALUE")] + [len(right) for _, right in rows]
    )
    edge = "┌" + "─" * (left_width + 2) + "┬" + "─" * (right_width + 2) + "┐"
    mid = "├" + "─" * (left_width + 2) + "┼" + "─" * (right_width + 2) + "┤"
    bottom = "└" + "─" * (left_width + 2) + "┴" + "─" * (right_width + 2) + "┘"
    print("\n" + paint("SESSION SUMMARY", "cyan", bold=True))
    print(edge)
    print(
        summary_row(
            paint("MEASURE", "cyan", bold=True),
            paint("COUNT / VALUE", "cyan", bold=True),
            left_width,
            right_width,
        )
    )
    print(mid)
    for left, right in rows:
        print(summary_row(left, paint(right, "green"), left_width, right_width))
    print(bottom)
    print("See Spark's live report:")
    print("  docker compose logs -f --tail=0 spark")
    print("Check Kafka messages:")
    print("  sh scripts/check_kafka.sh github-stars 10")
    print(
        "Spark runs a batch every 10 s, prints a report every 20 s, "
        "and Superset refreshes every 10 s."
    )


# Ask how the user wants to continue after a successful or cancelled draft.
def ask_add_another(has_last):
    options = [
        paint("  y = continue with a new event", "green"),
        paint("  n = stop", "red"),
    ]
    if has_last:
        options.extend(
            [
                paint("  s = same as last event but new event_id", "yellow"),
                paint("  m = send N copies with new ids", "cyan"),
            ]
        )
    card = render_card(
        None,
        "Add another event?",
        "Continue entering direct-to-Kafka events or finish this session.",
        "y / n" + (" / s / m" if has_last else ""),
        "y continues   n stops",
        "n",
        quick_picks=options,
    )

    # Accept only the displayed continue/stop/copy choices.
    def validator(value):
        allowed = ("y", "n", "s", "m") if has_last else ("y", "n")
        lowered = value.lower()
        if lowered not in allowed:
            return None, "choose one of the displayed options"
        return lowered, None

    return ask_field(
        card,
        "y / n" + (" / s / m" if has_last else ""),
        validator,
        default="n",
    )


# Ask for an integer number of copies from one to one hundred.
def ask_copy_count():
    # Enforce the requested one-to-one-hundred copy limit.
    def validator(value):
        try:
            count = int(value)
        except ValueError:
            return None, "enter a whole number from 1 to 100"
        if not 1 <= count <= 100:
            return None, "number must be from 1 to 100"
        return count, None

    card = render_card(
        None,
        "How many copies?",
        "Each copy gets a new event_id and Kafka key.",
        "1-100",
        "1   5   20",
        "1",
    )
    return ask_field(card, "1-100", validator, default="1")


# Send a copy of the last event with a newly generated id.
def send_same_as_last(last_event, sent_events, used_ids, repositories, settings):
    topic, original = last_event
    message = dict(original)
    message["event_id"] = new_event_id(used_ids)
    return send_event(
        topic,
        message,
        sent_events,
        used_ids,
        repositories,
        settings,
    )


# Send a requested number of copies, each with its own id and key.
def send_copies(
    count, last_event, sent_events, used_ids, repositories, settings
):
    topic, original = last_event
    all_sent = True
    for _ in range(count):
        message = dict(original)
        message["event_id"] = new_event_id(used_ids)
        if not send_event(
            topic,
            message,
            sent_events,
            used_ids,
            repositories,
            settings,
        ):
            all_sent = False
            break
    return all_sent


# Run the interactive event entry and summarize it on exit.
def run_interactive(settings):
    print_banner()
    readiness_error = check_kafka_ready(settings)
    if readiness_error:
        show_readiness_error(readiness_error)
        return 1
    sent_events = []
    used_ids = set()
    repositories = []
    last_event = None
    try:
        while True:
            topic = choose_topic(settings)
            _, message = collect_event(
                topic,
                settings,
                used_ids,
                repositories,
            )
            was_sent, message = review_and_send(
                topic,
                message,
                settings,
                sent_events,
                used_ids,
                repositories,
            )
            if was_sent:
                last_event = (topic, dict(message))
            next_action = ask_add_another(last_event is not None)
            if next_action == "n":
                break
            if next_action == "s" and last_event:
                if send_same_as_last(
                    last_event,
                    sent_events,
                    used_ids,
                    repositories,
                    settings,
                ):
                    last_event = (last_event[0], dict(sent_events[-1][1]))
            elif next_action == "m" and last_event:
                count = ask_copy_count()
                send_copies(
                    count,
                    last_event,
                    sent_events,
                    used_ids,
                    repositories,
                    settings,
                )
            elif next_action == "y":
                continue
        return 0
    except (EOFError, KeyboardInterrupt):
        print("\n" + paint("Input stopped.", "yellow"))
        return 0
    finally:
        print_summary(sent_events, settings)


# Send one kept event using every default without prompting.
def run_quick(settings):
    readiness_error = check_kafka_ready(settings)
    if readiness_error:
        show_readiness_error(readiness_error)
        return 1
    event_id = new_event_id(set())
    message = build_kept_message(
        event_id,
        "WatchEvent",
        "demo-org/rocket-ui",
        False,
        current_utc(),
    )
    sent_events = []
    used_ids = set()
    repositories = []
    succeeded = send_event(
        settings["kept_topic"],
        message,
        sent_events,
        used_ids,
        repositories,
        settings,
    )
    print_summary(sent_events, settings)
    return 0 if succeeded else 1


# Print each card type without checking Kafka or requesting input.
def run_demo_cards(settings):
    now = current_utc()
    today = now.split("T", 1)[0]
    sample = build_kept_message(
        "hand-demo-001",
        "WatchEvent",
        "demo-org/rocket-ui",
        False,
        now,
    )
    cards = [
        render_card(
            None,
            "Which topic?",
            "Choose the stream for this one event.",
            "1 or 2",
            "github-stars   github-dropped",
            "github-stars",
            quick_picks=[
                paint("1) github-stars (kept event)", "green"),
                paint("2) github-dropped (dropped record)", "red"),
            ],
        ),
        render_card(
            1,
            "event_id",
            "Unique id of the event. It is also the Kafka key. Sending the same id "
            "twice counts twice, because this path skips NiFi's duplicate check.",
            "text without spaces",
            "hand-1765731500-a1b2   evt-001",
            "auto unique id",
        ),
        render_card(
            2,
            "event_type",
            "What happened on GitHub. WatchEvent = a star.",
            "pick a number or type a name",
            "WatchEvent   PushEvent   IssuesEvent",
            "WatchEvent",
            quick_picks=event_type_options(settings["allowed_types"]),
        ),
        render_card(
            3,
            "repo",
            "The repository that received the event. Spark counts stars and activity per repository.",
            "owner/name",
            "facebook/react   torvalds/linux",
            "demo-org/rocket-ui",
            quick_picks=repo_options([]),
        ),
        render_card(
            4,
            "is_bot",
            "Is the actor a bot account? Real GitHub bots have a login ending in "
            "[bot]. We never ask for or send the login (privacy rule of this "
            "project); only this true/false flag is sent.",
            "y / n",
            "y = dependabot[bot]   n = a normal user",
            "n",
        ),
        render_card(
            5,
            "is_star",
            "Calculated automatically: is_star = true because event_type is WatchEvent.",
            "calculated boolean",
            "true for WatchEvent   false otherwise",
            "true",
            prompt=False,
        ),
        render_card(
            6,
            "created_at",
            "When the event happened (UTC). Spark uses it as the event time for windows. "
            "The current UTC time is added automatically.",
            "yyyy-MM-dd",
            "2026-12-14   current UTC date: " + today,
            today,
        ),
        render_card(
            1,
            "event_id",
            "Unique id of the event. It is also the Kafka key. Sending the same id "
            "twice counts twice, because this path skips NiFi's duplicate check.",
            "text without spaces",
            "hand-1765731500-a1b2   evt-001",
            "auto unique id",
            total=4,
        ),
        render_card(
            2,
            "event_type",
            "The event type recorded with this dropped record.",
            "free text (printable, up to 100 characters)",
            "MemberEvent   WatchEvent   PushEvent",
            "MemberEvent",
            total=4,
        ),
        render_card(
            3,
            "reason",
            "Why a dropped record is in the dropped topic.",
            "pick 1 or 2",
            "duplicate   not_relevant",
            "not_relevant",
            total=4,
            quick_picks=[
                paint("1) duplicate - same id was already seen", "yellow"),
                paint("2) not_relevant - filtered event", "yellow"),
            ],
        ),
        render_card(
            4,
            "created_at",
            "When the event happened (UTC). Spark uses it as the event time for windows. "
            "The current UTC time is added automatically.",
            "yyyy-MM-dd",
            "2026-12-14   current UTC date: " + today,
            today,
            total=4,
        ),
        render_card(
            None,
            "Dropped review",
            "Final JSON message for github-dropped. Spark counts the dropped reason.",
            "exact dropped schema",
            "event_id is also the Kafka key",
            "send, edit, or cancel",
            extra_lines=colored_json_lines(
                build_dropped_message(
                    "hand-demo-002",
                    "MemberEvent",
                    "not_relevant",
                    now,
                )
            ),
        ),
        render_card(
            None,
            "Send it?",
            "Confirm the reviewed event.",
            "y / e / c",
            "send   edit a field   cancel",
            "c",
            quick_picks=[
                paint("y = send", "green"),
                paint("e = edit", "yellow"),
                paint("c = cancel", "red"),
            ],
        ),
        render_card(
            None,
            "Review",
            "Final JSON message for github-stars. Spark adds a star for demo-org/rocket-ui.",
            "exact schema",
            "event_id is also the Kafka key",
            "send, edit, or cancel",
            extra_lines=colored_json_lines(sample),
        ),
        render_card(
            None,
            "Add another event?",
            "Continue or finish this session.",
            "y / n / s / m",
            "y continue   n stop   s same event   m copies",
            "n",
            quick_picks=[
                paint("y = continue", "green"),
                paint("s = same event, new id", "yellow"),
                paint("m = copies, new ids", "cyan"),
                paint("n = stop", "red"),
            ],
        ),
    ]
    for index, card in enumerate(cards):
        if index:
            print()
        print("\n".join(card))


# Show colorized command help without relying on argparse's plain help output.
def print_help():
    print_banner()
    print(paint("Usage:", "cyan", bold=True))
    print("  bash scripts/add_event.sh [--quick|--help]")
    print("  .\\scripts\\add_event.ps1 [--quick|--help]")
    print(paint("\nOptions:", "cyan", bold=True))
    print("  --quick       Send one kept WatchEvent using all defaults.")
    print("  --help        Show this colorized help.")
    print(paint("\nEvents go straight to Kafka and skip NiFi's duplicate and allow-list filters.", "yellow"))


# Parse supported command-line options.
def parse_args(argv):
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--quick", action="store_true")
    parser.add_argument("--demo-cards", action="store_true", help=argparse.SUPPRESS)
    return parser.parse_args(argv)


# Enable Windows terminal colors and UTF-8 output.
def configure_terminal():
    if os.name == "nt":
        os.system("")
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except (AttributeError, OSError):
        pass


# Dispatch help, demo, quick mode, or the interactive session.
def main(argv=None):
    configure_terminal()
    args_list = sys.argv[1:] if argv is None else argv
    if "--help" in args_list or "-h" in args_list:
        print_help()
        return 0
    args = parse_args(args_list)
    settings = load_settings()
    if args.demo_cards:
        run_demo_cards(settings)
        return 0
    if args.quick:
        return run_quick(settings)
    return run_interactive(settings)


if __name__ == "__main__":
    raise SystemExit(main())
