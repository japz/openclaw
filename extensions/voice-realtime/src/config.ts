import { z } from "zod";

export const VoiceRealtimeConfigSchema = z
  .object({
    enabled: z.boolean().default(false),
    openaiApiKey: z.string().min(1).optional(),
    model: z.string().min(1).default("gpt-4o-realtime-preview"),
    voice: z.string().min(1).default("alloy"),
    instructions: z.string().optional(),
    path: z.string().min(1).default("/voice/realtime"),
    authToken: z.string().min(1).optional(),
    sampleRate: z.number().int().positive().default(16000),
    port: z.number().int().min(1).max(65535).default(3335),
    greeting: z.string().optional(),
    silenceDurationMs: z.number().int().positive().default(800),
    vadThreshold: z.number().min(0).max(1).default(0.5),
  })
  .strict();

export type VoiceRealtimeConfig = z.infer<typeof VoiceRealtimeConfigSchema>;

export function resolveVoiceRealtimeConfig(
  config: VoiceRealtimeConfig,
): VoiceRealtimeConfig {
  const resolved = { ...config };
  resolved.openaiApiKey =
    resolved.openaiApiKey ?? process.env.OPENAI_API_KEY;
  return resolved;
}
