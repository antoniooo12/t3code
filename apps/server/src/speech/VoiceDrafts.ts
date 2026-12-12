// @effect-diagnostics nodeBuiltinImport:off - session-scoped, opaque filenames.
import * as NodeCrypto from "node:crypto";
import {
  type AuthSessionId,
  type ChatAttachment,
  ChatAttachmentId,
  type EnvironmentSpeechStatus,
  PROVIDER_SEND_TURN_MAX_ATTACHMENTS,
  PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
  SPEECH_MAX_OPTIONS_BYTES,
} from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { codexModelFamily } from "@t3tools/shared/model";
import { decodeSpeechPcmRequest } from "@t3tools/shared/speech";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import { createPendingAttachmentId, resolveAttachmentPath } from "../attachmentStore.ts";
import * as ServerConfig from "../config.ts";
import { encodeSpeechWav } from "./audio.ts";
import * as SpeechService from "./SpeechService.ts";

const lifetimeMs = 24 * 60 * 60 * 1000;
const marker = /\[voice:[0-9a-f]{32}\]/g;
export const hasVoiceDraft = (text: string) => text.includes("[voice:") && text.search(marker) >= 0;

export class VoiceDraftError extends Schema.TaggedError<
  VoiceDraftError,
  { readonly brand: unique symbol }
>()("VoiceDraftError", {
  message: Schema.String,
}) {}
const unavailable = () =>
  new VoiceDraftError({
    message:
      "Recording expired or belongs to another session. Record it again on this environment.",
  });

export const recordingStatus = (status: EnvironmentSpeechStatus): EnvironmentSpeechStatus =>
  status.supported && status.state !== "missing-model"
    ? { ...status, supportsStreaming: false, supportsBufferedStreaming: false }
    : {
        supported: true,
        state: "ready",
        modelId: "voice-message",
        model: "Voice messages",
        size: 0,
        supportsStreaming: false,
        supportsBufferedStreaming: false,
        supportsTranslation: false,
        acceleration: "auto",
        benchmarkTier: "cpu",
        modelUnloadTimeout: "immediately",
        gpuDevices: [],
      };

const make = Effect.gen(function* () {
  const environment = yield* HostProcess.Environment;
  if (environment.T3_VOICE_MESSAGES !== "1") return null;
  const config = yield* ServerConfig.ServerConfig;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const random = yield* SecureRandom.SecureRandom;
  const speech = yield* SpeechService.SpeechService;
  const directory = path.join(config.baseDir, "scratch", "voice-drafts");
  const fileFor = (session: AuthSessionId, token: string) =>
    path.join(
      directory,
      NodeCrypto.createHash("sha256").update(session).update(token).digest("hex") + ".pcm",
    );

  const fallback = environment.T3_VOICE_FALLBACK_MODEL;
  if (fallback) {
    yield* speech.status.pipe(
      Effect.flatMap((status) =>
        status.supported && status.state === "missing-model"
          ? speech.linkModels(fallback).pipe(Effect.asVoid)
          : Effect.void,
      ),
      Effect.catch(() => Effect.logWarning("Could not prepare the voice transcription model.")),
    );
  }

  const expired = Effect.fn("VoiceDrafts.expired")(function* (file: string) {
    const stat = yield* fs.stat(file);
    const mtime = Option.getOrUndefined(stat.mtime);
    return (
      !mtime ||
      Number(stat.size) > SpeechService.MAX_SPEECH_BYTES + SPEECH_MAX_OPTIONS_BYTES + 4 ||
      (yield* Clock.currentTimeMillis) - mtime.getTime() >= lifetimeMs
    );
  });
  const sweep = Effect.gen(function* () {
    const names = yield* fs.readDirectory(directory).pipe(Effect.orElseSucceed(() => []));
    for (const name of names) {
      if (!/^[0-9a-f]{64}\.pcm$/.test(name)) continue;
      const file = path.join(directory, name);
      yield* expired(file).pipe(
        Effect.flatMap((stale) => (stale ? fs.remove(file) : Effect.void)),
        Effect.ignore,
      );
    }
  });
  yield* sweep.pipe(Effect.repeat(Schedule.spaced("1 hour")), Effect.forkScoped);

  const save = Effect.fn("VoiceDrafts.save")(function* (session: AuthSessionId, body: Uint8Array) {
    yield* Effect.try({
      try: () => SpeechService.decodeSpeechPcm(decodeSpeechPcmRequest(body).pcm),
      catch: () =>
        new SpeechService.SpeechInvalidAudioError({
          byteLength: body.byteLength,
          message: "Invalid recording.",
        }),
    });
    const text = "[voice:" + (yield* random.uuidV4()).replaceAll("-", "") + "]";
    yield* fs.makeDirectory(directory, { recursive: true, mode: 0o700 }).pipe(
      Effect.andThen(fs.writeFile(fileFor(session, text), body, { flag: "wx", mode: 0o600 })),
      Effect.mapError(
        (cause) => new SpeechService.SpeechOperationError({ operation: "save recording", cause }),
      ),
    );
    return text;
  });

  const read = Effect.fn("VoiceDrafts.read")(function* (session: AuthSessionId, token: string) {
    const file = fileFor(session, token);
    if (yield* expired(file).pipe(Effect.mapError(unavailable))) return yield* unavailable();
    const body = yield* fs.readFile(file).pipe(Effect.mapError(unavailable));
    return yield* Effect.try({ try: () => decodeSpeechPcmRequest(body), catch: unavailable });
  });

  const attach = Effect.fn("VoiceDrafts.attach")(function* (pcm: Uint8Array, index: number) {
    const audio = yield* Effect.try({
      try: () => new Uint8Array(encodeSpeechWav(SpeechService.decodeSpeechPcm(pcm))),
      catch: unavailable,
    });
    const attachment: ChatAttachment = {
      type: "file",
      id: ChatAttachmentId.make(createPendingAttachmentId("wav")),
      name: "voice-message-" + index + ".wav",
      mimeType: "audio/wav",
      sizeBytes: audio.byteLength,
    };
    const file = resolveAttachmentPath({ attachmentsDir: config.attachmentsDir, attachment });
    if (!file) return yield* unavailable();
    // AttachmentClaims copies this upload into the target thread. Keep only the private draft for retries.
    yield* Effect.addFinalizer(() => fs.remove(file, { force: true }).pipe(Effect.ignore));
    yield* fs
      .writeFile(file, audio, { flag: "wx", mode: 0o600 })
      .pipe(
        Effect.mapError(() => new VoiceDraftError({ message: "Could not attach the recording." })),
      );
    return attachment;
  });

  const resolve = Effect.fn("VoiceDrafts.resolve")(function* (
    session: AuthSessionId,
    text: string,
    model: string,
  ) {
    const tokens = text.match(marker) ?? [];
    if (tokens.length > PROVIDER_SEND_TURN_MAX_ATTACHMENTS)
      return yield* new VoiceDraftError({ message: "Too many recordings in one message." });
    const audio = codexModelFamily(model) === "gpt-6.3-astra";
    const attachments: ChatAttachment[] = [];
    const replacements = new Map<string, string>();
    for (const token of new Set(tokens)) {
      const { pcm, options } = yield* read(session, token);
      if (audio) {
        attachments.push(yield* attach(pcm, attachments.length + 1));
        replacements.set(token, "");
      } else {
        const transcript = yield* speech.transcribe(pcm, options).pipe(
          Effect.mapError(
            () =>
              new VoiceDraftError({
                message: "Could not transcribe the recording. Check Settings → Voice and retry.",
              }),
          ),
        );
        if (!transcript.trim())
          return yield* new VoiceDraftError({ message: "No speech detected. Record again." });
        replacements.set(token, transcript.trim());
      }
    }
    const resolved = text.replace(marker, (token) => replacements.get(token) ?? "").trim();
    if (resolved.length > PROVIDER_SEND_TURN_MAX_INPUT_CHARS)
      return yield* new VoiceDraftError({ message: "Voice message is too long." });
    return { text: resolved, attachments };
  });
  return { save, resolve };
});

export type VoiceDraftService = NonNullable<Effect.Success<typeof make>>;
export class VoiceDrafts extends Context.Reference<VoiceDraftService | null>(
  "t3/speech/VoiceDrafts",
  { defaultValue: () => null },
) {}
export const layer = Layer.effect(VoiceDrafts, make);
