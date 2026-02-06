/**
 * OpenAI Realtime Conversation Session
 *
 * Full speech-to-speech via the OpenAI Realtime API (GPT-4o).
 * Audio in (pcm16 24kHz) → GPT-4o conversation → audio out (pcm16 24kHz).
 * No separate STT/LLM/TTS pipeline needed.
 */

import WebSocket from "ws";

export interface RealtimeSessionConfig {
  apiKey: string;
  model: string;
  voice: string;
  instructions?: string;
  silenceDurationMs: number;
  vadThreshold: number;
}

export interface RealtimeSessionCallbacks {
  onAudioDelta?: (audio: Buffer) => void;
  onAudioDone?: () => void;
  onTranscript?: (text: string) => void;
  onInputTranscript?: (text: string) => void;
  onSpeechStart?: () => void;
  onError?: (err: unknown) => void;
}

/**
 * Manages a single conversation session with the OpenAI Realtime API.
 */
export class RealtimeConversationSession {
  private static readonly MAX_RECONNECT_ATTEMPTS = 5;
  private static readonly RECONNECT_DELAY_MS = 1000;

  private ws: WebSocket | null = null;
  private connected = false;
  private closed = false;
  private reconnectAttempts = 0;
  private sessionConfigured = false;

  private readonly config: RealtimeSessionConfig;
  private readonly callbacks: RealtimeSessionCallbacks;

  constructor(config: RealtimeSessionConfig, callbacks: RealtimeSessionCallbacks) {
    this.config = config;
    this.callbacks = callbacks;
  }

  async connect(): Promise<void> {
    this.closed = false;
    this.reconnectAttempts = 0;
    return this.doConnect();
  }

  private async doConnect(): Promise<void> {
    return new Promise((resolve, reject) => {
      const url = "wss://api.openai.com/v1/realtime";

      this.ws = new WebSocket(url, {
        headers: {
          Authorization: `Bearer ${this.config.apiKey}`,
          "OpenAI-Beta": "realtime=v1",
        },
      });

      this.ws.on("open", () => {
        console.log("[RealtimeSession] WebSocket connected");
        this.connected = true;
        this.reconnectAttempts = 0;
        this.sessionConfigured = false;

        this.sendEvent({
          type: "session.update",
          session: {
            model: this.config.model,
            voice: this.config.voice,
            instructions: this.config.instructions ?? "You are a helpful assistant.",
            input_audio_format: "pcm16",
            output_audio_format: "pcm16",
            input_audio_transcription: { model: "gpt-4o-mini-transcribe" },
            turn_detection: {
              type: "server_vad",
              threshold: this.config.vadThreshold,
              prefix_padding_ms: 300,
              silence_duration_ms: this.config.silenceDurationMs,
            },
            modalities: ["text", "audio"],
          },
        });

        resolve();
      });

      this.ws.on("message", (data: Buffer) => {
        try {
          const event = JSON.parse(data.toString());
          this.handleEvent(event);
        } catch (e) {
          console.error("[RealtimeSession] Failed to parse event:", e);
        }
      });

      this.ws.on("error", (error) => {
        console.error("[RealtimeSession] WebSocket error:", error);
        if (!this.connected) {
          reject(error);
        }
      });

      this.ws.on("close", (code, reason) => {
        console.log(
          `[RealtimeSession] WebSocket closed (code: ${code}, reason: ${reason?.toString() || "none"})`,
        );
        this.connected = false;
        this.sessionConfigured = false;

        if (!this.closed) {
          void this.attemptReconnect();
        }
      });

      setTimeout(() => {
        if (!this.connected) {
          reject(new Error("Realtime session connection timeout"));
        }
      }, 10000);
    });
  }

  private async attemptReconnect(): Promise<void> {
    if (this.closed) return;

    if (
      this.reconnectAttempts >=
      RealtimeConversationSession.MAX_RECONNECT_ATTEMPTS
    ) {
      console.error(
        `[RealtimeSession] Max reconnect attempts (${RealtimeConversationSession.MAX_RECONNECT_ATTEMPTS}) reached`,
      );
      return;
    }

    this.reconnectAttempts++;
    const delay =
      RealtimeConversationSession.RECONNECT_DELAY_MS *
      2 ** (this.reconnectAttempts - 1);
    console.log(
      `[RealtimeSession] Reconnecting ${this.reconnectAttempts}/${RealtimeConversationSession.MAX_RECONNECT_ATTEMPTS} in ${delay}ms...`,
    );

    await new Promise((resolve) => setTimeout(resolve, delay));
    if (this.closed) return;

    try {
      await this.doConnect();
      console.log("[RealtimeSession] Reconnected successfully");
    } catch (error) {
      console.error("[RealtimeSession] Reconnect failed:", error);
    }
  }

  /**
   * Send PCM audio (24kHz pcm16) to the conversation.
   */
  sendAudio(audio: Buffer): void {
    if (!this.connected) return;
    this.sendEvent({
      type: "input_audio_buffer.append",
      audio: audio.toString("base64"),
    });
  }

  /**
   * Cancel any in-progress response (for barge-in).
   */
  cancelResponse(): void {
    if (!this.connected) return;
    this.sendEvent({ type: "response.cancel" });
  }

  /**
   * Inject a greeting by creating a user message and triggering a response.
   */
  injectGreeting(text: string): void {
    if (!this.connected) return;
    this.sendEvent({
      type: "conversation.item.create",
      item: {
        type: "message",
        role: "user",
        content: [{ type: "input_text", text }],
      },
    });
    this.sendEvent({ type: "response.create" });
  }

  close(): void {
    this.closed = true;
    if (this.ws) {
      this.ws.close();
      this.ws = null;
    }
    this.connected = false;
  }

  isConnected(): boolean {
    return this.connected;
  }

  private handleEvent(event: Record<string, unknown>): void {
    const type = event.type as string;

    switch (type) {
      case "session.created":
        console.log("[RealtimeSession] Session created");
        break;

      case "session.updated":
        console.log("[RealtimeSession] Session configured");
        this.sessionConfigured = true;
        break;

      case "input_audio_buffer.speech_started":
        console.log("[RealtimeSession] Speech started (barge-in)");
        this.callbacks.onSpeechStart?.();
        break;

      case "input_audio_buffer.speech_stopped":
        console.log("[RealtimeSession] Speech stopped");
        break;

      case "input_audio_buffer.committed":
        break;

      case "response.audio.delta": {
        const delta = event.delta as string | undefined;
        if (delta) {
          const buf = Buffer.from(delta, "base64");
          this.callbacks.onAudioDelta?.(buf);
        }
        break;
      }

      case "response.audio.done":
        this.callbacks.onAudioDone?.();
        break;

      case "response.audio_transcript.done": {
        const transcript = event.transcript as string | undefined;
        if (transcript) {
          console.log(
            `[RealtimeSession] Assistant: ${transcript.substring(0, 120)}`,
          );
          this.callbacks.onTranscript?.(transcript);
        }
        break;
      }

      case "conversation.item.input_audio_transcription.completed": {
        const transcript = event.transcript as string | undefined;
        if (transcript) {
          console.log(
            `[RealtimeSession] User: ${transcript.substring(0, 120)}`,
          );
          this.callbacks.onInputTranscript?.(transcript);
        }
        break;
      }

      case "response.created":
      case "response.output_item.added":
      case "response.content_part.added":
      case "response.audio_transcript.delta":
      case "response.content_part.done":
      case "response.output_item.done":
      case "response.done":
      case "conversation.item.created":
        // Expected lifecycle events, no action needed
        break;

      case "error": {
        const errData = event.error as Record<string, unknown> | undefined;
        console.error("[RealtimeSession] Error:", errData);
        this.callbacks.onError?.(errData);
        break;
      }

      default:
        console.log(
          `[RealtimeSession] Unhandled event: ${type}`,
          JSON.stringify(event).substring(0, 200),
        );
        break;
    }
  }

  private sendEvent(event: unknown): void {
    if (this.ws?.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify(event));
    }
  }
}
