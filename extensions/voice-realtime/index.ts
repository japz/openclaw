import http from "node:http";
import {
  VoiceRealtimeConfigSchema,
  resolveVoiceRealtimeConfig,
  type VoiceRealtimeConfig,
} from "./src/config.js";
import { PbxStreamHandler } from "./src/pbx-stream.js";

const voiceRealtimeConfigSchema = {
  parse(value: unknown): VoiceRealtimeConfig {
    const raw =
      value && typeof value === "object" && !Array.isArray(value)
        ? (value as Record<string, unknown>)
        : {};

    const enabled = typeof raw.enabled === "boolean" ? raw.enabled : false;

    return VoiceRealtimeConfigSchema.parse({ ...raw, enabled });
  },
  uiHints: {
    enabled: { label: "Enable Voice Realtime" },
    openaiApiKey: { label: "OpenAI API Key", sensitive: true },
    model: { label: "Realtime Model", advanced: true },
    voice: { label: "Voice" },
    instructions: { label: "System Instructions" },
    path: { label: "WebSocket Path", advanced: true },
    authToken: { label: "Auth Token", sensitive: true },
    sampleRate: { label: "PBX Sample Rate (Hz)", advanced: true },
    port: { label: "Listen Port", advanced: true },
    greeting: { label: "Greeting Text" },
    silenceDurationMs: { label: "Silence Duration (ms)", advanced: true },
    vadThreshold: { label: "VAD Threshold", advanced: true },
  },
};

const voiceRealtimePlugin = {
  id: "voice-realtime",
  name: "Voice Realtime",
  description:
    "Speech-to-speech voice plugin via OpenAI Realtime API (GPT-4o)",
  configSchema: voiceRealtimeConfigSchema,
  register(api: {
    pluginConfig: unknown;
    logger: { info: (...a: unknown[]) => void; warn: (...a: unknown[]) => void; error: (...a: unknown[]) => void };
    registerService: (svc: { id: string; start: () => Promise<void>; stop: () => Promise<void> }) => void;
  }) {
    const config = resolveVoiceRealtimeConfig(
      voiceRealtimeConfigSchema.parse(api.pluginConfig),
    );

    let server: http.Server | null = null;
    let handler: PbxStreamHandler | null = null;

    api.registerService({
      id: "voice-realtime",
      start: async () => {
        if (!config.enabled) {
          api.logger.info("[voice-realtime] Plugin disabled");
          return;
        }

        if (!config.openaiApiKey) {
          api.logger.error(
            "[voice-realtime] No openaiApiKey configured (set in config or OPENAI_API_KEY env)",
          );
          return;
        }

        handler = new PbxStreamHandler(config);
        server = http.createServer((_req, res) => {
          res.writeHead(404);
          res.end();
        });

        server.on("upgrade", (request, socket, head) => {
          const url = new URL(
            request.url ?? "/",
            `http://${request.headers.host}`,
          );
          if (url.pathname === config.path) {
            handler!.handleUpgrade(request, socket, head);
          } else {
            socket.write("HTTP/1.1 404 Not Found\r\n\r\n");
            socket.destroy();
          }
        });

        await new Promise<void>((resolve) => {
          server!.listen(config.port, () => {
            api.logger.info(
              `[voice-realtime] Listening on ws://0.0.0.0:${config.port}${config.path}`,
            );
            resolve();
          });
        });
      },

      stop: async () => {
        if (handler) {
          handler.closeAll();
          handler = null;
        }
        if (server) {
          await new Promise<void>((resolve) => {
            server!.close(() => resolve());
          });
          server = null;
        }
        api.logger.info("[voice-realtime] Stopped");
      },
    });
  },
};

export default voiceRealtimePlugin;
