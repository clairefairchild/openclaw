import { createHash } from "node:crypto";
import { normalizeOptionalString } from "@openclaw/normalization-core";
import { isRecord } from "@openclaw/normalization-core/record-coerce";
import { truncateUtf16Safe } from "@openclaw/normalization-core/utf16-slice";
import { buildControlUiSessionPath } from "@openclaw/session-url-contract";
import type { WebPushNotificationCategory } from "../../packages/gateway-protocol/src/schema/push.js";
import { sessionCreatorProfileId } from "../config/sessions/session-entry-provenance.js";
import type { OpenClawConfig } from "../config/types.openclaw.js";
import { createCronExecutionId } from "../cron/run-id.js";
import { sanitizeExecApprovalDisplayText } from "../infra/exec-approval-text-sanitize.js";
import { classifySessionKind } from "../sessions/classify-session-kind.js";
import {
  isWebPushQuietHours,
  normalizeWebPushDisplayLabel,
  webPushAgentAllowed,
  webPushCategoryEnabled,
} from "../infra/push-web-preferences.js";
import {
  hasBoundWebPushSubscriptions,
  prepareWebPushNotificationSender,
  type BoundWebPushSubscription,
} from "../infra/push-web.js";
import { createSubsystemLogger } from "../logging/subsystem.js";
import {
  isOpenClawMessageToolMirrorAssistantMessage,
  isTranscriptOnlyOpenClawAssistantMessage,
} from "../shared/transcript-only-openclaw-assistant.js";
import { resolveControlUiWebPushUrl } from "./control-ui-shared.js";
import { resolveExplicitSessionName } from "./session-title-state.js";
import { QUESTIONS_SCOPE } from "./method-scopes.js";
import { isNamedOperatorRoleEnforcementEnabled } from "./operator-role-enforcement.js";
import { ADMIN_SCOPE, READ_SCOPE } from "./operator-scopes.js";
import type { GatewayBroadcastOpts } from "./server-broadcast-types.js";
import type { SessionRowProjection } from "./session-row-projection.js";
import { canReceiveSessionEvent, resolveSessionVisibility } from "./session-sharing.js";
import type { SessionViewerPresenceDeclarations } from "./session-viewer-presence.js";
import {
  listCurrentWebPushTargets,
  withCurrentWebPushAuthority,
  webPushTargetClient,
  webPushSessionAccess,
} from "./web-push-authority.js";
import { currentWebPushAgentIcon, prepareWebPushAgentIcon } from "./web-push-avatar.js";

const EVENT_PUSH_TTL_SECONDS = 5 * 60;
const log = createSubsystemLogger("gateway/web-push");

type EventNotification = {
  category: WebPushNotificationCategory;
  title: string;
  body: string;
  identifiedBody?: string;
  tag: string;
  path?: string;
};

export type HumanMentionWebPush = {
  id: string;
  recipientProfileId: string;
  sessionKey: string;
  agentId: string;
  senderLabel?: string;
  sessionTitle?: string;
  prepare: () => Promise<void>;
  isCurrent: () => boolean;
};

function resolveEventWebPushNotification(
  event: string,
  payload: unknown,
): EventNotification | null {
  const value = isRecord(payload) ? payload : null;
  if (!value) {
    return null;
  }
  if (event === "question.requested") {
    const id = normalizeWebPushDisplayLabel(value.id) ?? "pending";
    const questionId = normalizeOptionalString(value.id);
    return {
      category: "agent-question",
      title: "OpenClaw needs an answer",
      body: "An agent has a question for you.",
      tag: `openclaw-question-${id}`,
      ...(questionId ? { path: `ask/${encodeURIComponent(questionId)}` } : {}),
    };
  }
  if (
    event === "chat" &&
    value.state === "final" &&
    value.yielded !== true &&
    !isTranscriptOnlyOpenClawAssistantMessage(value.message)
  ) {
    const runId = normalizeWebPushDisplayLabel(value.runId) ?? "finished";
    return {
      category: "agent-finished",
      title: "OpenClaw agent finished",
      body: "An agent completed its response.",
      tag: `openclaw-agent-finished-${runId}`,
    };
  }
  if (event === "cron" && value.action === "finished" && value.status === "error") {
    const job = isRecord(value.job) ? value.job : null;
    const jobId = normalizeOptionalString(value.jobId);
    const jobTag = normalizeWebPushDisplayLabel(jobId) ?? "failed";
    const jobName = normalizeWebPushDisplayLabel(job?.name);
    const query = new URLSearchParams();
    if (jobId) {
      query.set("job", jobId);
      const runId =
        normalizeOptionalString(value.runId) ??
        (typeof value.runAtMs === "number" &&
        Number.isSafeInteger(value.runAtMs) &&
        value.runAtMs >= 0
          ? createCronExecutionId(jobId, value.runAtMs)
          : undefined);
      if (runId) {
        query.set("run", runId);
      }
    }
    return {
      category: "scheduled-task-failed",
      title: "OpenClaw scheduled task failed",
      body: "A scheduled task needs attention.",
      ...(jobName ? { identifiedBody: `${jobName} needs attention.` } : {}),
      tag: `openclaw-cron-failed-${jobTag}`,
      path: `automations${query.size ? `?${query}` : ""}`,
    };
  }
  return null;
}

/**
 * A preview is a separate, browser-local disclosure. It never derives text from
 * prompts, transcript history, tool output, attachment blocks, or event labels.
 */
function finalReplyPreview(params: {
  payload: unknown;
  cfg: OpenClawConfig;
  sessionKey: string | undefined;
  sessionKeys: readonly string[];
  targetProfileId: string | null;
  storedProfileId: string | null;
  entry: import("../config/sessions/types.js").SessionEntry | undefined;
  currentEntry: import("../config/sessions/types.js").SessionEntry | undefined;
  currentMembership: ReadonlySet<string> | undefined;
  canonicalKey: string | undefined;
}): { title: string; body: string } | null {
  const { payload, sessionKey, sessionKeys, targetProfileId, storedProfileId, entry } = params;
  if (
    !entry ||
    !params.currentEntry ||
    entry.sessionId !== params.currentEntry.sessionId ||
    entry.updatedAt !== params.currentEntry.updatedAt ||
    entry.lifecycleRevision !== params.currentEntry.lifecycleRevision ||
    resolveSessionVisibility(entry) !== resolveSessionVisibility(params.currentEntry) ||
    entry.createdActor?.id !== params.currentEntry.createdActor?.id ||
    entry.createdActor?.type !== params.currentEntry.createdActor?.type ||
    sessionCreatorProfileId(entry.createdActor) !==
      sessionCreatorProfileId(params.currentEntry.createdActor) ||
    entry.owner?.actor.type !== params.currentEntry.owner?.actor.type ||
    entry.owner?.actor.id !== params.currentEntry.owner?.actor.id ||
    entry.incognito !== params.currentEntry.incognito ||
    entry.parentSessionKey !== params.currentEntry.parentSessionKey ||
    entry.spawnedBy !== params.currentEntry.spawnedBy ||
    !sessionKey ||
    sessionKeys.length !== 1 ||
    sessionKeys[0] !== sessionKey ||
    params.canonicalKey !== sessionKey ||
    !targetProfileId ||
    storedProfileId !== targetProfileId ||
    entry.createdVia !== "operator" ||
    entry.createdActor?.type !== "human" ||
    entry.createdActor.source !== "profile" ||
    entry.createdActor.id !== targetProfileId ||
    (entry.owner &&
      (entry.owner.actor.type !== "human" || entry.owner.actor.id !== targetProfileId)) ||
    classifySessionKind(sessionKey, entry) !== "direct" ||
    entry.spawnedBy ||
    entry.chatType === "channel" ||
    entry.chatType === "group" ||
    entry.parentSessionKey ||
    entry.parentSessionId ||
    (entry.spawnDepth !== undefined && entry.spawnDepth !== 0) ||
    entry.incognito === true ||
    entry.delivery?.kind === "external" ||
    entry.delivery?.kind === "internal" ||
    entry.groupId ||
    entry.groupChannel ||
    entry.subject ||
    (entry.participantCount !== undefined && entry.participantCount > 1) ||
    entry.participants?.some(
      (person) => person.identity.type !== "profile" || person.identity.id !== targetProfileId,
    ) ||
    (resolveSessionVisibility(entry) !== "draft" &&
      !(resolveSessionVisibility(entry) === "shared" &&
        !isNamedOperatorRoleEnforcementEnabled(params.cfg) &&
        entry.participantCount === 1 &&
        params.currentMembership?.size === 1 &&
        params.currentMembership.has(targetProfileId) &&
        entry.participants?.length === 1 &&
        entry.participants[0]?.identity.type === "profile" &&
        entry.participants[0].identity.id === targetProfileId))
  ) {
    return null;
  }
  const value = isRecord(payload) ? payload : null;
  const message = isRecord(value?.message) ? value.message : null;
  if (
    value?.state !== "final" ||
    value.yielded === true ||
    value.sessionKey !== sessionKey ||
    !message ||
    message.role !== "assistant" ||
    message.isError === true ||
    message.stopReason === "error" ||
    message.errorMessage !== undefined ||
    message.errorCode !== undefined ||
    message.provider === "openclaw" ||
    isTranscriptOnlyOpenClawAssistantMessage(message) ||
    isOpenClawMessageToolMirrorAssistantMessage(message) ||
    message.openclawDeliveryMirror !== undefined ||
    message.tool_calls !== undefined ||
    message.toolCalls !== undefined ||
    !Array.isArray(message.content) ||
    message.content.length !== 1
  ) {
    return null;
  }
  const block = isRecord(message.content[0]) ? message.content[0] : null;
  if (
    !block ||
    block.type !== "text" ||
    typeof block.text !== "string" ||
    Object.keys(block).some((key) => key !== "type" && key !== "text")
  ) {
    return null;
  }
  const title = normalizeWebPushDisplayLabel(resolveExplicitSessionName(entry));
  const raw = block.text.trim();
  if (!title || !raw) {
    return null;
  }
  // Redact the complete bounded reply before truncating: a cutoff in the
  // middle of a credential must never evade the redaction matcher.
  if (raw.length > 256 * 1024) {
    return null;
  }
  const sanitized = sanitizeExecApprovalDisplayText(raw).trim();
  const truncated = sanitized.length > 220;
  const body = truncateUtf16Safe(sanitized, truncated ? 219 : 220).trimEnd();
  if (!body) {
    return null;
  }
  return { title, body: truncated ? `${body}…` : body };
}

/** Routes attention events to offline browsers without expanding live session visibility. */
export function createEventWebPushDelivery(
  getRuntimeConfig: () => OpenClawConfig,
  viewers?: Pick<SessionViewerPresenceDeclarations, "isViewedOnDevice">,
  getSessionRowProjection?: () => Pick<SessionRowProjection, "readCapabilityEntry"> | undefined,
) {
  const deliver = (
    notification: EventNotification,
    event: string,
    payload?: unknown,
    opts?: GatewayBroadcastOpts,
    mention?: HumanMentionWebPush,
  ): void => {
    let stage = "subscriptions";
    void (async () => {
      if (!(await hasBoundWebPushSubscriptions())) {
        return;
      }
      stage = "sender";
      const sender = await prepareWebPushNotificationSender();
      stage = "authority";
      const agentId = normalizeOptionalString(
        opts?.agentId ?? (isRecord(payload) ? payload.agentId : undefined),
      );
      const sessionKeys = opts?.sessionKeys ?? [];
      const preparedIcon = mention
        ? undefined
        : await prepareWebPushAgentIcon(getRuntimeConfig(), agentId);
      const groupedResults = await withCurrentWebPushAuthority(
        {
          getRuntimeConfig,
          sessionKeys,
          agentId,
          preparePublication: mention?.prepare,
          includePreviewEntries: notification.category === "agent-finished",
        },
        (authority) => {
          const { cfg } = authority;
          const recipientProfileId =
            mention &&
            authority.profile?.readCurrentIdentity(mention.recipientProfileId)?.profileId;
          if (mention && !recipientProfileId) {
            return undefined;
          }
          const sessionKey = mention?.sessionKey ?? sessionKeys[0];
          const sessionPath = sessionKey
            ? buildControlUiSessionPath({
                namespace: "chat",
                sessionKey,
                fallbackAgentId: agentId,
                mainKey: cfg.session?.mainKey,
                exactKey: true,
              })
            : undefined;
          if (mention && !sessionPath) {
            return undefined;
          }
          const path = notification.path ?? sessionPath?.slice(1) ?? "sessions";
          const url = resolveControlUiWebPushUrl(cfg, path);
          const targets = listCurrentWebPushTargets({
            ...authority,
            requiredScopes:
              notification.category === "agent-question"
                ? [READ_SCOPE, QUESTIONS_SCOPE]
                : [READ_SCOPE],
            ...(mention ? { visibilityScopes: [ADMIN_SCOPE] } : {}),
          });
          // Only an unambiguous session can be matched against one device's viewer declarations.
          const viewedSessionKey = sessionKeys.length === 1 ? sessionKeys[0] : undefined;
          const agentLabel = normalizeWebPushDisplayLabel(agentId);
          const agentIcon = currentWebPushAgentIcon(cfg, preparedIcon);
          const groups = new Map<
            string,
            {
              title: string;
              body: string;
              icon?: string;
              subscriptions: BoundWebPushSubscription[];
            }
          >();
          for (const target of targets) {
            if (mention && target.userProfileId !== recipientProfileId) {
              continue;
            }
            const { preferences } = target;
            if (
              !webPushCategoryEnabled(preferences, notification.category) ||
              isWebPushQuietHours(preferences) ||
              !webPushAgentAllowed(preferences, agentId)
            ) {
              continue;
            }
            const client = webPushTargetClient(target);
            if (
              sessionKeys.length > 0 &&
              !canReceiveSessionEvent({
                cfg,
                client,
                prepared: webPushSessionAccess(authority, client),
                sessionKeys,
                ...(agentId ? { agentId } : {}),
                event,
                payload,
              })
            ) {
              continue;
            }
            if (isNamedOperatorRoleEnforcementEnabled(cfg) && sessionKeys.length === 0) {
              // Multi-user events without an authoritative session owner are not broadcast offline.
              continue;
            }
            if (
              notification.category === "agent-finished" &&
              viewedSessionKey !== undefined &&
              viewers?.isViewedOnDevice(target.subscription.deviceId, viewedSessionKey) === true
            ) {
              // This device already shows the reply; other devices and categories still notify.
              continue;
            }
            let identifiedBody = notification.identifiedBody;
            if (
              notification.category === "agent-finished" &&
              preferences.detailLevel !== "private" &&
              sessionKeys.length === 1 &&
              sessionKey
            ) {
              // Read resident metadata only after authorization; never infer a title from content.
              const authorized = authority.sessions.get(sessionKey)?.target;
              const entry = authorized
                ? getSessionRowProjection?.()?.readCapabilityEntry({
                    agentId: authorized.agentId,
                    storePath: authorized.storePath,
                    key: authorized.canonicalKey,
                  })?.entry
                : undefined;
              const completionLabel = normalizeWebPushDisplayLabel(
                entry?.sessionId === authorized?.entry.sessionId ? entry?.label : undefined,
              );
              if (completionLabel) {
                identifiedBody = `${completionLabel}: ${notification.body}`;
              }
            }
            const preview =
              notification.category === "agent-finished" &&
              preferences.replyPreviews &&
              preferences.detailLevel === "detailed"
                ? finalReplyPreview({
                    payload,
                    cfg,
                    sessionKey,
                    sessionKeys,
                    targetProfileId: target.userProfileId,
                    storedProfileId: target.subscription.userProfileId,
                    entry: sessionKey ? authority.previewEntries.get(sessionKey) : undefined,
                    currentEntry: sessionKey
                      ? authority.sessions.get(sessionKey)?.target?.entry
                      : undefined,
                    currentMembership: sessionKey
                      ? authority.sessions.get(sessionKey)?.membership
                      : undefined,
                    canonicalKey: sessionKey
                      ? authority.sessions.get(sessionKey)?.target?.canonicalKey
                      : undefined,
                  })
                : null;
            const prefix = preferences.label ? `${preferences.label} · ` : "";
            const title = preview?.title ?? `${prefix}${notification.title}`;
            const body =
              preview?.body ??
              (preferences.detailLevel === "private"
                ? notification.body
                : (identifiedBody ??
                  (agentLabel ? `${agentLabel}: ${notification.body}` : notification.body)));
            const icon = preferences.detailLevel === "private" ? undefined : agentIcon;
            const key = JSON.stringify({ title, body, icon });
            const group = groups.get(key) ?? { title, body, icon, subscriptions: [] };
            group.subscriptions.push(target.subscription);
            groups.set(key, group);
          }
          // The mention owner fences dismissal, expiry, session replacement and Gateway
          // teardown after preparation. No awaited work may separate it from the send.
          if (mention && !mention.isCurrent()) {
            return undefined;
          }
          const topic = createHash("sha256")
            .update(notification.tag)
            .digest("base64url")
            .slice(0, 32);
          return {
            start: () => {
              stage = "delivery";
              return Promise.all(
                [...groups.values()].map((group) =>
                  sender({
                    subscriptions: group.subscriptions,
                    payload: {
                      title: group.title,
                      body: group.body,
                      ...(group.icon ? { icon: group.icon } : {}),
                      tag: notification.tag,
                      renotify: false,
                      url,
                    },
                    deliveryOptions: {
                      TTL: EVENT_PUSH_TTL_SECONDS,
                      urgency: notification.category.includes("failed") ? "high" : "normal",
                      topic,
                    },
                  }),
                ),
              );
            },
          };
        },
      );
      if (!groupedResults) {
        return;
      }
      const results = groupedResults.flat();
      const failed = results.filter((result) => !result.ok).length;
      if (failed > 0) {
        log.warn("event Web Push delivery failed", {
          category: notification.category,
          attempted: results.length,
          failed,
        });
      }
    })().catch(() => {
      // Provider errors may contain endpoints, keys or payload bytes.
      log.warn("event Web Push delivery could not complete", {
        category: notification.category,
        stage,
        retry: false,
      });
    });
  };

  return {
    handleEvent(event: string, payload: unknown, opts?: GatewayBroadcastOpts): void {
      const notification = resolveEventWebPushNotification(event, payload);
      if (notification) {
        deliver(notification, event, payload, opts);
      }
    },
    deliverMention(this: void, mention: HumanMentionWebPush): void {
      const senderLabel = normalizeWebPushDisplayLabel(mention.senderLabel) ?? "Someone";
      const sessionTitle = normalizeWebPushDisplayLabel(mention.sessionTitle);
      const id = createHash("sha256").update(mention.id).digest("base64url");
      deliver(
        {
          category: "human-mentioned",
          title: "OpenClaw mention",
          body: "Someone mentioned you in a conversation.",
          identifiedBody: `${senderLabel} mentioned you${sessionTitle ? ` in ${sessionTitle}` : ""}.`,
          tag: `openclaw-mention-${id}`,
        },
        "human-mentioned",
        undefined,
        { agentId: mention.agentId, sessionKeys: [mention.sessionKey] },
        mention,
      );
    },
  };
}
