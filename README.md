# Meshdelta

Meshdelta is a WIP Meshtastic<->Delta Chat bridge

# How to setup
## Requirements
1. Python
2. [meshage](https://pypi.org/project/meshage/)
3. [deltachat-rpc-client](https://pypi.org/project/deltachat-rpc-client/)

## Configuration
1. Create `mqtt.conf` and specify your values; one broker is enough for most setups

```ini
[mqtt]
host=mqtt.meshtastic.org
port=8883
username=meshdev
password=large4cats
root_topic=msh/US
userid=<random user id>
admin_email=admin@example.com

[keys]
longfast=1PG7OiApB1nwvP+rz05pAQ==

[chats]
longfast=13
```

2. Copy bot's `accounts` dir to same place as bot.py
Launch bot with `python bot.py`

### Several brokers

Each broker lives in its own connection, subscribes with its own identity and maps
its own channels onto Delta Chat chats:

```ini
[general]
brokers = home, public
admin_email = admin@example.com

[broker:home]
host = 192.168.1.10
port = 1883
username = mesh
password = secret
root_topic = msh/EU
userid = 11223344
label = Home Mail

[keys:home]
home-longfast = 1PG7OiApB1nwvP+rz05pAQ==

[chats:home]
home-longfast = 14

[broker:public]
host = mqtt.meshtastic.org
port = 8883
username = meshdev
password = large4cats
root_topic = msh/US
userid = 11223344

[keys:public]
longfast = 1PG7OiApB1nwvP+rz05pAQ==

[chats:public]
longfast = 13
```

Rules of the multi-broker form:

* `[general] brokers` lists the brokers, in this order; without it the bot reads
  `[mqtt]`/`[keys]`/`[chats]` as one broker named `default` (the old single-broker
  file keeps working unchanged).
* Every listed broker needs a `[broker:<name>]` section; `[keys:<name>]` and
  `[chats:<name>]` are optional when that broker bridges nothing.
* `[chats:<name>]` maps **channel = Delta Chat chat id**.
* A chat id may be used by one broker only. If two brokers map the same chat id the
  first one wins and the bot prints a warning at startup — the chat cannot tell
  which server you meant.
* `admin_email` belongs to the account, not to a broker: put it in `[general]`
  (or in the legacy `[mqtt]` section).
* Environment overrides keep working: `MQTT_HOST`, `MQTT_PORT`, … for the legacy
  broker, `MQTT_<NAME>_HOST`, `MQTT_<NAME>_PORT`, … for the others
  (`MQTT_PUBLIC_HOST` for `[broker:public]`).
* A packet heard by two brokers is bridged once: the bot remembers `(sender, packet
  id)` pairs for five minutes, because Meshtastic relays the same packet to every
  gateway that hears it.
* Brokers are independent: one being unreachable or reconnecting does not stop the
  others, and the bot keeps serving Delta Chat either way.

# What is missing
1. Something other?

## Admin Commands
You can configure an `admin_email` in `mqtt.conf` to enable the bot administrator to manage backup mail transports (relays) via Delta Chat:
- `/transports` — Show configured mail relays.
- `/addtransport <user@example.com> <password123>` — Add a backup mail relay.
- `/rmtransport <user@example.com>` — Remove a mail relay.
- `/setprimary <user@example.com>` — Set a specific transport as primary.

The bot automatically retries failed messages using backup transports with an exponential backoff.

support the project - 
monero:48zwQPpAqkKLJSnavwE29vBx1ejWB8dexhemqXz2dWKJbWaukbREefF3pRws3dfPn3cdNAcKUNhrQPGKntNL1rkMM6EKPuo