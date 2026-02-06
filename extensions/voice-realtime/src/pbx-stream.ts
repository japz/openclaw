/**
 * PBX Stream Handler for Voice Realtime
 *
 * WebSocket server that bridges FreeSwitch (mod_audio_stream) ←→ OpenAI Realtime API.
 * Each WebSocket connection represents one call session.
 */

import crypto from "node:crypto";
import type { IncomingMessage } from "node:http";
import type { Duplex } from "node:stream";
import { WebSocket, WebSocketServer } from "ws";
import type { VoiceRealtimeConfig } from "./config.js";
import { resamplePcm } from "./audio-utils.js";
import { RealtimeConversationSession } from "./realtime-session.js";

/** OpenAI Realtime API expects/produces pcm16 at 24kHz. */
const OPENAI_SAMPLE_RATE = 24000;

interface PbxSession {
  callId: string;
  ws: WebSocket;
  realtimeSession: RealtimeConversationSession;
}

/**
 * Manages WebSocket connections from FreeSwitch and bridges audio
 * to/from the OpenAI Realtime API for full speech-to-speech.
 */
export class PbxStreamHandler {
  private wss: WebSocketServer | null = null;
  private sessions = new Map<string, PbxSession>();
  private config: VoiceRealtimeConfig;

  constructor(config: VoiceRealtimeConfig) {
    this.config = config;
  }

  /**
   * Handle WebSocket upgrade for PBX stream connections.
   */
  handleUpgrade(request: IncomingMessage, socket: Duplex, head: Buffer): void {
    const token = this.getQueryToken(request);
    if (this.config.authToken && token !== this.config.authToken) {
      console.warn(
        "[VoiceRealtime] Rejecting connection: invalid or missing auth token",
      );
      socket.write("HTTP/1.1 401 Unauthorized\r\n\r\n");
      socket.destroy();
      return;
    }

    if (!this.wss) {
      this.wss = new WebSocketServer({ noServer: true });
      this.wss.on("connection", (ws: WebSocket, req: IncomingMessage) =>
        this.handleConnection(ws, req),
      );
    }

    this.wss.handleUpgrade(request, socket, head, (ws) => {
      this.wss?.emit("connection", ws, request);
    });
  }

  /**
   * Close all sessions and the WebSocket server.
   */
  closeAll(): void {
    for (const [, session] of this.sessions) {
      session.realtimeSession.close();
      session.ws.close();
    }
    this.sessions.clear();
    if (this.wss) {
      this.wss.close();
      this.wss = null;
    }
  }

  private async handleConnection(
    ws: WebSocket,
    request: IncomingMessage,
  ): Promise<void> {
    const callId = crypto.randomUUID();
    const queryParams = this.getQueryParams(request);
    const from = queryParams.get("from") ?? "unknown";
    const to = queryParams.get("to") ?? "unknown";
    console.log(
      `[VoiceRealtime] New connection, callId: ${callId}, from: ${from}, to: ${to}`,
    );

    if (!this.config.openaiApiKey) {
      console.error("[VoiceRealtime] No OpenAI API key configured, closing");
      ws.close(1008, "No API key");
      return;
    }

    // Create the Realtime conversation session
    const realtimeSession = new RealtimeConversationSession(
      {
        apiKey: this.config.openaiApiKey,
        model: this.config.model,
        voice: this.config.voice,
        instructions: this.config.instructions,
        silenceDurationMs: this.config.silenceDurationMs,
        vadThreshold: this.config.vadThreshold,
      },
      {
        onAudioDelta: (audio) => {
          if (ws.readyState !== WebSocket.OPEN) return;
          // Resample from OpenAI 24kHz to PBX sample rate
          const resampled = resamplePcm(
            audio,
            OPENAI_SAMPLE_RATE,
            this.config.sampleRate,
          );
          // Send as mod_audio_stream JSON format
          const msg = JSON.stringify({
            type: "streamAudio",
            data: {
              audioDataType: "raw",
              sampleRate: this.config.sampleRate,
              audioData: resampled.toString("base64"),
            },
          });
          ws.send(msg);
        },

        onAudioDone: () => {
          console.log(`[VoiceRealtime] Response audio complete (${callId})`);
        },

        onTranscript: (text) => {
          console.log(
            `[VoiceRealtime] [${callId}] Assistant: ${text.substring(0, 120)}`,
          );
        },

        onInputTranscript: (text) => {
          console.log(
            `[VoiceRealtime] [${callId}] User: ${text.substring(0, 120)}`,
          );
        },

        onSpeechStart: () => {
          // Barge-in: cancel any in-progress response when user starts speaking
          realtimeSession.cancelResponse();
        },

        onError: (err) => {
          console.error(`[VoiceRealtime] [${callId}] OpenAI error:`, err);
        },
      },
    );

    const session: PbxSession = { callId, ws, realtimeSession };
    this.sessions.set(callId, session);

    // Connect to OpenAI Realtime API
    try {
      await realtimeSession.connect();
      console.log(
        `[VoiceRealtime] [${callId}] Connected to OpenAI Realtime API`,
      );

      // Inject greeting if configured
      if (this.config.greeting) {
        realtimeSession.injectGreeting(this.config.greeting);
      }
    } catch (err) {
      console.error(
        `[VoiceRealtime] [${callId}] Failed to connect to OpenAI:`,
        err,
      );
      ws.close(1011, "OpenAI connection failed");
      this.sessions.delete(callId);
      return;
    }

    // Handle incoming audio from FreeSwitch
    let frameCount = 0;
    let lastFrameLog = 0;
    ws.on("message", (data: Buffer, isBinary: boolean) => {
      if (!isBinary) {
        console.log(
          `[VoiceRealtime] Received TEXT frame (${callId}): ${String(data).substring(0, 200)}`,
        );
        return;
      }

      const buf = Buffer.isBuffer(data) ? data : Buffer.from(data as ArrayBuffer);

      frameCount++;
      const now = Date.now();
      if (frameCount === 1 || frameCount === 10 || now - lastFrameLog > 5000) {
        const sampleCount = Math.floor(buf.length / 2);
        let sumSquares = 0;
        let minSample = 32767;
        let maxSample = -32768;
        for (let i = 0; i < sampleCount; i++) {
          const sample = buf.readInt16LE(i * 2);
          sumSquares += sample * sample;
          if (sample < minSample) minSample = sample;
          if (sample > maxSample) maxSample = sample;
        }
        const rms = Math.sqrt(sumSquares / sampleCount);
        console.log(
          `[VoiceRealtime] Frame ${frameCount}: ${buf.length}B, RMS=${rms.toFixed(1)}, range=[${minSample},${maxSample}] (${callId})`,
        );
        lastFrameLog = now;
      }

      // Resample from PBX sample rate to OpenAI 24kHz
      const resampled = resamplePcm(
        buf,
        this.config.sampleRate,
        OPENAI_SAMPLE_RATE,
      );
      realtimeSession.sendAudio(resampled);
    });

    ws.on("close", () => {
      console.log(`[VoiceRealtime] Connection closed: ${callId}`);
      this.handleDisconnect(callId);
    });

    ws.on("error", (error) => {
      console.error(`[VoiceRealtime] WebSocket error (${callId}):`, error);
    });
  }

  private handleDisconnect(callId: string): void {
    const session = this.sessions.get(callId);
    if (!session) return;

    session.realtimeSession.close();
    this.sessions.delete(callId);
    console.log(
      `[VoiceRealtime] Session cleaned up: ${callId} (${this.sessions.size} remaining)`,
    );
  }

  private getQueryToken(request: IncomingMessage): string | undefined {
    return this.getQueryParams(request).get("token") ?? undefined;
  }

  private getQueryParams(request: IncomingMessage): URLSearchParams {
    if (!request.url || !request.headers.host) {
      return new URLSearchParams();
    }
    try {
      const url = new URL(request.url, `http://${request.headers.host}`);
      return url.searchParams;
    } catch {
      return new URLSearchParams();
    }
  }
}
