# Build a QQ AI Agent with nanobot

This guide connects nanobot to QQ through the official `qq` channel using botpy. Start with private messages, then optionally enable group text observation. For OneBot v11 workflows, see the Napcat section in the full chat-apps reference.

## What this guide builds

- a QQ bot application
- the `qq` channel enabled in nanobot
- one pairing-approved QQ private sender
- a running nanobot gateway

## Prerequisites

- A normal reply in your existing nanobot WebUI or CLI. If you have not reached that point, complete [Quick Start](../quick-start.md) first.

- Access to the QQ Open Platform.
- A QQ account added to the bot sandbox for testing.

## Continue from your running instance

If you are already chatting in the WebUI, keep it open and continue below. It has already started the gateway. To reopen it later, use the same installation's `nanobot webui` command; there is no need to install nanobot again.

For terminal or server setup, use the manual configuration section below. Reuse the config/home and executable from your working instance. Docker users should use the [container commands](../deployment.md#docker-compose).

## Enable the QQ channel

In **Channels → QQ**, scan the QR code with mobile QQ. nanobot saves the AppID and Secret automatically, enables the channel, and follows any installation or restart prompt.

Choose **Enter credentials manually** to use existing credentials. **Rebind bot** may interrupt other apps using this QQ bot. If the App Secret is reset, the old secret becomes invalid and those apps need the new secret.

<details>
<summary>Manual configuration</summary>

Install the optional channel dependency:

```bash
nanobot plugins enable qq
```

In the QQ Open Platform, create a bot application and copy the AppID and AppSecret. Add your QQ account to the sandbox test members, then merge this snippet into `~/.nanobot/config.json`:

```json
{
  "channels": {
    "qq": {
      "enabled": true,
      "appId": "YOUR_APP_ID",
      "secret": "YOUR_APP_SECRET",
      "msgFormat": "plain"
    }
  }
}
```

Omitting `allowFrom` enables pairing-only mode. A new private sender should get a pairing code before normal agent access.

</details>

## Direct text replies

By default, answers to private text messages appear in one bubble as nanobot writes them. QQ streams Markdown even if **Message format** is set to plain text. To wait for the full answer instead, turn off **Stream direct text replies as Markdown** in QQ settings or set `channels.qq.streaming` to `false`. Group chats, guild DMs, slash commands and requests with attachments are unchanged.

Tool updates can appear separately. If QQ rejects streaming before the first update, nanobot sends a regular reply. Long answers may continue in a second message. If QQ doesn't confirm delivery, you may see an incomplete reply because nanobot won't resend the whole answer.

## Apply the settings

In the WebUI, follow any restart prompt and keep the launcher running for the first test. You do not need to start another gateway. For unattended operation afterward, use [background or service mode](../cli-reference.md#gateway).

For manual config changes, restart the existing gateway through its owning terminal, `nanobot gateway restart` for background mode, or its service/container supervisor. If none is running, start `nanobot gateway` and leave it running. Run diagnostic CLI commands in a separate terminal using the same installation and config.

## Test a message

Send the QQ bot a private message from a sandbox account. It should return a pairing code. Return to the WebUI pairing prompt and enter the code from your own private chat. Only a matching pending code is approved; do not enter another person's code. Then send your message again.

<details>
<summary>Terminal-only pairing</summary>

In a separate local terminal, using the same instance:

```bash
nanobot agent -m "/pairing approve ABCD-EFGH"
```

Replace the example code with your actual code.

</details>

Send the message again after approval.

## Optional group text observation

Check that your AppID and target group have access to [receive-all group events](https://bot.q.qq.com/wiki/develop/api-v2/autogen/event/group_message_create.html). The gateway uses the existing group and C2C intent. Local settings cannot grant this permission.

Observation is off by default. Add the following fields under `channels.qq`, keeping your existing credentials and allowed senders. Use the group's `group_openid` and each allowed sender's `member_openid`. The existing `allowFrom` setting also applies to private messages.

```json
{
  "allowFrom": ["example-friend", "example-member"],
  "groupAgent": {
    "enabled": true,
    "groups": ["example-group"],
    "batchSeconds": 120
  }
}
```

Use `"groups": ["*"]` only to opt in every group for which QQ grants this bot receive-all access, including future groups. The setting is off by default and does not change member authorization.

Ordinary text from allowed members is batched in a separate session per listed group. The agent can stay silent or send a [passive text reply](https://bot.q.qq.com/wiki/develop/api-v2/autogen/api/v2_groups_group_openid_messages.post.html) without a quote card. The latest observed message in the turn supplies the reply ID. If it is missing or at least 60 minutes old, nothing is sent. Observation skips bots and attachments and sends no processing notice. Direct mentions and private messages keep their usual handling.

## Security notes

- Prefer pairing-only mode for first setup. Add `allowFrom` only when you want a static allowlist.
- Keep sandbox testing separate from production publishing.
- Store QQ AppSecret through environment variables for deployed services.
- Use Napcat only when you intentionally need a QQ account bridge and group chat features.

## Troubleshooting

- If private messages do not arrive, confirm the sender is in the QQ bot sandbox and the gateway is running.
- For plain text in private chats, set `streaming` to `false` and `msgFormat` to `"plain"`.
- If a first private message returns a pairing code, approve it before testing normal replies.
- If mentions arrive but ordinary text does not, check receive-all permissions, the group OpenID, sender access and the batch interval.

## Next: memory, automations, MCP tools

- [Chat Apps reference](../chat-apps.md)
- [Pairing](../configuration.md#pairing)
- [AI Agent Memory](./ai-agent-memory.md)
- [Configure MCP tools](./configure-mcp-tools.md)


## Group image retention

Received group images have stable `i123`-style IDs. The gateway downloads
the original image once into a content-addressed temporary cache and includes
image blocks in active model context. The cache is private, managed by the
gateway, and should be treated as read-only by the agent. Raw QQ CDN URLs are
not stored.

The **Group image retention (days)** setting (`channels.qq.imageRetentionDays`)
defaults to `1` (24 hours after receipt). The gateway protects uncompressed,
pending and checkpointed context references, and keeps images for 24 hours
after their last explicit cache access through an image tool. Cleanup therefore may occur later than the
configured minimum. The agent can use `get_image` to read an image that
remains cached. To keep an important original, explicitly request
`get_image` with `mode: "path"` and use bash `cp` to copy the returned
read-only temporary file into the workspace, using the suggested extension.
The copied file is independent of the cache; no permanent copy is made
automatically. After cache eviction the image is
unavailable by ID, because the transient QQ CDN address is no longer retained.

Upgrading from the earlier image cache schema automatically drops the obsolete
`url` column from the attachment mapping table, preserving existing IDs,
digests, cached images and session references. This is a one-way removal of the original URLs; back up the session database
before upgrading. Existing backups are unchanged. If rolling back to a release
that expects the old schema, stop the gateway and run the following against
its active `sessions.sqlite3` (after confirming that `url` is absent):

```sql
ALTER TABLE qq_images ADD COLUMN url TEXT NOT NULL DEFAULT '';
```

This schema-only rollback preserves all new message and image IDs, references
and cached binary files. The retired CDN URLs remain intentionally empty; cache
hits still work, while evicted old images cannot be recovered from those URLs.
An older gateway can store URLs on future incoming events until re-upgraded.
