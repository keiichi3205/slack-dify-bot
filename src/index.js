/**
 * src/index.js
 *
 * Slack（Socket Mode）で @メンションを受け取り、Dify（Cloud）の streaming(SSE) で回答を生成し、
 * Slackのスレッドに「処理中… → 段階更新 → 確定」を返します。
 *
 * 必要な .env（例）
 *   SLACK_BOT_TOKEN="xoxb-..."
 *   SLACK_APP_TOKEN="xapp-..."
 *   SLACK_SIGNING_SECRET="..."
 *   ALLOWED_CHANNEL_ID="C0123456789"   # 空なら全チャンネル許可
 *   DIFY_API_KEY="..."
 *
 * Prisma（SQLite）を使い、スレッド履歴と会話IDを保存します。
 */

require("dotenv").config();

const { App } = require("@slack/bolt");
const PQueue = require("p-queue").default;
const { PrismaClient } = require("@prisma/client");

const prisma = new PrismaClient();

const ALLOWED_CHANNEL_ID = (process.env.ALLOWED_CHANNEL_ID || "").trim();
const THREAD_HISTORY_LIMIT = 20;
const QUERY_MAX_CHARS = 8000;

const difyQueue = new PQueue({ concurrency: 2 });

const app = new App({
  token: process.env.SLACK_BOT_TOKEN,
  signingSecret: process.env.SLACK_SIGNING_SECRET,
  socketMode: true,
  appToken: process.env.SLACK_APP_TOKEN,
});

let botUserId = null;

/** ---------- Utilities ---------- */
function extractUserMentionIds(text) {
  const ids = new Set();
  if (!text) return ids;
  const re = /<@([A-Z0-9]+)>/g;
  let m;
  while ((m = re.exec(text)) !== null) ids.add(m[1]);
  return ids;
}

function extractSpecialMentions(text) {
  const s = new Set();
  if (!text) return s;
  const re = /<!(here|channel|everyone)>/g;
  let m;
  while ((m = re.exec(text)) !== null) s.add(m[1]);
  return s;
}

// 許可していないメンションだけ「通知しない形」に変換して残す
function sanitizeMentionsForSlack(text, allowedUserIds, allowedSpecial) {
  if (!text) return text;

  let out = text;

  // ユーザーメンション: <@U...>
  out = out.replace(/<@([A-Z0-9]+)>/g, (full, id) => {
    if (allowedUserIds && allowedUserIds.has(id)) return full;
    return `\`${full}\``; // 見た目は残すが通知させない
  });

  // 特殊メンション: <!here> <!channel> <!everyone>
  out = out.replace(/<!(here|channel|everyone)>/g, (full, key) => {
    if (allowedSpecial && allowedSpecial.has(key)) return full;
    // こちらもコード表示（通知しない）
    return key === "here" ? "`@here`" : key === "channel" ? "`@channel`" : "`@everyone`";
  });

  return out;
}

// 先頭メンションの二重付与を避ける
function prependCallerMentionOnce(text, slackUserId) {
  const mention = `<@${slackUserId}>`;
  const trimmed = (text || "").trimStart();
  if (trimmed.startsWith(mention)) return text;
  return `${mention}\n${text || ""}`;
}

function isAllowedChannel(channelId) {
  if (!ALLOWED_CHANNEL_ID) return true;
  return channelId === ALLOWED_CHANNEL_ID;
}

function threadTsOf(event) {
  return event.thread_ts || event.ts;
}

function formatSlackLinks(text) {
  if (!text) return text;
  return text.replace(/(https?:\/\/[^\s>]+)/g, (url) => {
    if (url.startsWith("<") && url.endsWith(">")) return url;
    return `<${url}>`;
  });
}

function stripBotMention(text) {
  if (!text) return "";
  if (!botUserId) return text.trim();
  return text.replaceAll(`<@${botUserId}>`, "").trim();
}

function clampText(s, maxChars) {
  if (!s) return "";
  if (s.length <= maxChars) return s;
  return s.slice(s.length - maxChars);
}

function buildQuery(history, question) {
  const lines = history
    .map((m) => `${m.isBot ? "assistant" : "user"}: ${m.text}`)
    .join("\n");

  const q = [
    "[Thread history]",
    lines || "(no history)",
    "",
    "[User question]",
    question,
  ].join("\n");

  return clampText(q, QUERY_MAX_CHARS);
}

function isConversationNotExistsError(e) {
  const msg = String(e?.message || e);
  return (
    msg.includes("Dify API error: 404") &&
    msg.includes('"code":"not_found"') &&
    msg.includes("Conversation Not Exists")
  );
}

/**
 * Slackイベントの重複実行（再送）対策
 * - ProcessedEvent(workspaceId, eventId) が UNIQUE になっている前提
 */
async function markProcessed(workspaceId, eventId) {
  try {
    await prisma.processedEvent.create({ data: { workspaceId, eventId } });
    return true;
  } catch {
    return false;
  }
}

/** ---------- Dify (streaming / SSE) ---------- */

/**
 * Dify streaming を SSE として受信し、answer差分を onDelta に流す
 * onDelta には { type: 'append'|'replace', text: string } を渡す
 *
 * 戻り値: { conversationId, finalText }
 */
async function callDifyStreaming({ query, user, conversationId, onDelta } = {}) {
  if (!query) throw new Error("Dify query is empty.");

  const safeOnDelta =
    typeof onDelta === "function" ? onDelta : async () => {};

  const payload = {
    query,
    user,
    inputs: {},
    response_mode: "streaming",
    auto_generate_name: false,
    ...(conversationId ? { conversation_id: conversationId } : {}),
  };

  const controller = new AbortController();
  const hardTimeoutMs = 120_000;
  const timer = setTimeout(() => controller.abort(), hardTimeoutMs);

  let res;
  try {
    res = await fetch("https://api.dify.ai/v1/chat-messages", {
      method: "POST",
      headers: {
        Authorization: `Bearer ${process.env.DIFY_API_KEY}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify(payload),
      signal: controller.signal,
    });
  } catch (e) {
    clearTimeout(timer);
    if (e.name === "AbortError") {
      throw new Error(`Dify request timed out after ${hardTimeoutMs}ms`);
    }
    throw e;
  }

  if (!res.ok) {
    clearTimeout(timer);
    const text = await res.text().catch(() => "");
    throw new Error(`Dify API error: ${res.status} ${text}`);
  }

  const ct = res.headers.get("content-type") || "";
  if (!ct.includes("text/event-stream")) {
    clearTimeout(timer);
    const text = await res.text().catch(() => "");
    throw new Error(`Unexpected content-type: ${ct} body=${text}`);
  }

  const reader = res.body.getReader();
  const decoder = new TextDecoder("utf-8");

  let buffer = "";
  let dataLines = [];
  let finalConversationId = conversationId || null;
  let finalText = "";

  const flushEvent = async () => {
    if (dataLines.length === 0) return;
    const data = dataLines.join("\n").trim();
    dataLines = [];

    if (!data || data === "[DONE]") return;

    let evt;
    try {
      evt = JSON.parse(data);
    } catch {
      return;
    }

    if (evt.conversation_id) finalConversationId = evt.conversation_id;

    if (typeof evt.answer === "string" && evt.answer.length) {
      const replace =
        evt.event === "message_replace" || evt.event === "text_replace";

      if (replace) {
        finalText = evt.answer;
        await safeOnDelta({ type: "replace", text: evt.answer });
      } else {
        finalText += evt.answer;
        await safeOnDelta({ type: "append", text: evt.answer });
      }
    }
  };

  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;

      buffer += decoder.decode(value, { stream: true });

      const lines = buffer.split("\n");
      buffer = lines.pop() || "";

      for (const raw of lines) {
        const line = raw.replace(/\r$/, "");

        if (line === "") {
          await flushEvent();
          continue;
        }
        if (line.startsWith(":")) continue;

        if (line.startsWith("data:")) {
          dataLines.push(line.slice(5).trim());
          continue;
        }
      }
    }

    await flushEvent();
  } finally {
    clearTimeout(timer);
  }

  return { conversationId: finalConversationId, finalText };
}

/** ---------- Slack: message event (store thread history) ---------- */

app.event("message", async ({ body, event }) => {
  const workspaceId = body.team_id;
  const eventId = body.event_id;

  if (!workspaceId || !eventId) return;
  if (!(await markProcessed(workspaceId, eventId))) return;

  if (!isAllowedChannel(event.channel)) return;

  if (event.subtype === "message_changed" && event.message) {
    const msg = event.message;
    const threadTs = msg.thread_ts || msg.ts;

    await prisma.threadSession.upsert({
      where: {
        workspaceId_channelId_threadTs: {
          workspaceId,
          channelId: event.channel,
          threadTs,
        },
      },
      update: {},
      create: { workspaceId, channelId: event.channel, threadTs },
    });

    await prisma.threadMessage.updateMany({
      where: {
        workspaceId,
        channelId: event.channel,
        messageTs: msg.ts,
      },
      data: { text: msg.text || "", rawJson: JSON.stringify(msg) },
    });
    return;
  }

  if (event.subtype === "message_deleted" && event.deleted_ts) {
    await prisma.threadMessage.updateMany({
      where: {
        workspaceId,
        channelId: event.channel,
        messageTs: event.deleted_ts,
      },
      data: { text: "(deleted)" },
    });
    return;
  }

  if (!event.ts) return;

  const threadTs = threadTsOf(event);

  await prisma.threadSession.upsert({
    where: {
      workspaceId_channelId_threadTs: {
        workspaceId,
        channelId: event.channel,
        threadTs,
      },
    },
    update: {},
    create: { workspaceId, channelId: event.channel, threadTs },
  });

  await prisma.threadMessage.upsert({
    where: {
      workspaceId_channelId_messageTs: {
        workspaceId,
        channelId: event.channel,
        messageTs: event.ts,
      },
    },
    update: { text: event.text || "", rawJson: JSON.stringify(event) },
    create: {
      workspaceId,
      channelId: event.channel,
      threadTs,
      messageTs: event.ts,
      userId: event.user || null,
      isBot: Boolean(event.bot_id),
      text: event.text || "",
      rawJson: JSON.stringify(event),
    },
  });
});

/** ---------- Slack: app_mention -> Dify -> thread reply ---------- */

app.event("app_mention", async ({ body, event, client }) => {
  const workspaceId = body.team_id;
  const eventId = body.event_id;

  if (!workspaceId || !eventId) return;
  if (!(await markProcessed(workspaceId, eventId))) return;

  if (!isAllowedChannel(event.channel)) return;

  const channelId = event.channel;
  const threadTs = threadTsOf(event);
  const slackUserId = event.user;

  // Difyの user は「スレッド固定」にする（別ユーザーが同一スレッドで呼んでも壊れない）
  const difyUser = `slack_thread:${workspaceId}:${channelId}:${threadTs}`;

  const question = stripBotMention(event.text);
  // 許可するメンション：呼び出しユーザー + 質問文に含まれるメンション
  const allowedUserMentions = extractUserMentionIds(question);
  allowedUserMentions.add(slackUserId);

  // @here/@channel/@everyone も、質問に含まれていた場合だけ許可
  const allowedSpecialMentions = extractSpecialMentions(question);

  if (!question) {
    await client.chat.postMessage({
      channel: channelId,
      thread_ts: threadTs,
      text: "質問内容が空でした。例： @bot 〇〇について教えて",
      mrkdwn: true,
      link_names: true,
    });
    return;
  }

  difyQueue
    .add(async () => {
      const session = await prisma.threadSession.findUnique({
        where: {
          workspaceId_channelId_threadTs: { workspaceId, channelId, threadTs },
        },
      });

      const recent = await prisma.threadMessage.findMany({
        where: { workspaceId, channelId, threadTs },
        orderBy: { messageTs: "desc" },
        take: THREAD_HISTORY_LIMIT,
      });
      const history = recent.reverse();

      const query = buildQuery(history, question);

      const placeholder = await client.chat.postMessage({
        channel: channelId,
        thread_ts: threadTs,
        text: "処理中です…",
        mrkdwn: true,
      });

      let acc = "";
      let lastUpdate = 0;

      const onDelta = async ({ type, text }) => {
        if (type === "replace") acc = text;
        else acc += text;

        const now = Date.now();
        if (now - lastUpdate > 1200) {
          lastUpdate = now;
          await client.chat.update({
            channel: channelId,
            ts: placeholder.ts,
            text: clampText(acc, 3500),
            mrkdwn: true,
          });
        }
      };

      let result;
      try {
        result = await callDifyStreaming({
          query,
          user: difyUser,
          conversationId: session?.difyConversationId || null,
          onDelta,
        });
      } catch (e) {
        // conversation_id 不整合（別ユーザー呼び出し / APIキー更新 / データ不整合）なら、新規会話としてやり直す
        if (!isConversationNotExistsError(e)) throw e;

        result = await callDifyStreaming({
          query,
          user: difyUser,
          conversationId: null,
          onDelta,
        });

        if (result?.conversationId) {
          await prisma.threadSession.upsert({
            where: {
              workspaceId_channelId_threadTs: { workspaceId, channelId, threadTs },
            },
            update: { difyConversationId: result.conversationId },
            create: {
              workspaceId,
              channelId,
              threadTs,
              difyConversationId: result.conversationId,
            },
          });
        }
      }

        // 最終回答本文（Difyが出したもの）
        const finalAnswerBody =
        (acc && acc.trim()) ||
        (result?.finalText && result.finalText.trim()) ||
        "(回答が取得できませんでした)";

        // リンク整形 → メンション制御（許可制以外は通知しない） → 呼び出しユーザーだけ先頭メンション
        const bodyWithLinks = formatSlackLinks(finalAnswerBody);
        const bodySafe = sanitizeMentionsForSlack(bodyWithLinks, allowedUserMentions, allowedSpecialMentions);
        const slackText = prependCallerMentionOnce(bodySafe, slackUserId);

        await client.chat.update({
        channel: channelId,
        ts: placeholder.ts,
        text: slackText,
        mrkdwn: true,
        link_names: true,
        unfurl_links: true,
        unfurl_media: true,
        });


      // conversation_id 保存（初回のみ）
      if (!session?.difyConversationId && result?.conversationId) {
        await prisma.threadSession.upsert({
          where: {
            workspaceId_channelId_threadTs: { workspaceId, channelId, threadTs },
          },
          update: { difyConversationId: result.conversationId },
          create: {
            workspaceId,
            channelId,
            threadTs,
            difyConversationId: result.conversationId,
          },
        });
      }

      // bot返信をDB保存（履歴に入れる）
      await prisma.threadMessage.upsert({
        where: {
          workspaceId_channelId_messageTs: {
            workspaceId,
            channelId,
            messageTs: placeholder.ts,
          },
        },
        update: { text: slackText, isBot: true },
        create: {
          workspaceId,
          channelId,
          threadTs,
          messageTs: placeholder.ts,
          isBot: true,
          text: slackText,
        },
      });
    })
    .catch(async (e) => {
      const msg = `エラーが発生しました。再試行してください。\n原因: ${String(
        e?.message || e
      )}`;

      await client.chat.postMessage({
        channel: event.channel,
        thread_ts: threadTsOf(event),
        text: msg,
        mrkdwn: true,
        link_names: true,
      });
    });
});

/** ---------- Boot ---------- */

(async () => {
  try {
    console.log("[BOOT] starting...");

    console.log("[ENV] has SLACK_BOT_TOKEN:", Boolean(process.env.SLACK_BOT_TOKEN));
    console.log("[ENV] has SLACK_APP_TOKEN:", Boolean(process.env.SLACK_APP_TOKEN));
    console.log("[ENV] has SLACK_SIGNING_SECRET:", Boolean(process.env.SLACK_SIGNING_SECRET));
    console.log("[ENV] has DIFY_API_KEY:", Boolean(process.env.DIFY_API_KEY));
    console.log("[ENV] ALLOWED_CHANNEL_ID:", ALLOWED_CHANNEL_ID || "(allow all)");

    console.log("[SLACK] calling auth.test...");
    const auth = await app.client.auth.test({
      token: process.env.SLACK_BOT_TOKEN,
    });
    botUserId = auth.user_id;
    console.log("[SLACK] auth.test ok. botUserId =", botUserId);

    console.log("[SLACK] starting app (socket mode)...");
    await app.start();

    console.log("[OK] Slack bot is running (Socket Mode).");
  } catch (e) {
    console.error("[FATAL] failed to start:", e);
    process.exit(1);
  }
})();

process.on("unhandledRejection", (reason) => {
  console.error("[FATAL] unhandledRejection:", reason);
});
process.on("uncaughtException", (err) => {
  console.error("[FATAL] uncaughtException:", err);
});
