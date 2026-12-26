import { api } from "@/services/api";
import type { Readiness } from "@/types/health";

export async function fetchReadiness(signal?: AbortSignal): Promise<Readiness> {
  const response = await api.get<Readiness>("/health/ready", {
    signal,
    // 503 is a real answer here: the backend is running but Postgres is down.
    validateStatus: (status) => status === 200 || status === 503,
  });
  return response.data;
}
