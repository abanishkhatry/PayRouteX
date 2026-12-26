/** Mirrors `Readiness` in backend/app/api/health.py. */
export interface Readiness {
  status: "ok" | "degraded" | "unavailable";
  dependencies: Record<string, "up" | "down">;
}
