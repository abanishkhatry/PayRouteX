import { cn } from "cn";

import { Badge } from "@/components/ui/badge";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { useReadiness } from "@/hooks/useReadiness";
import type { Readiness } from "@/types/health";

const OVERALL: Record<Readiness["status"], { label: string; className: string }> = {
  ok: { label: "All systems up", className: "bg-success text-white" },
  degraded: { label: "Degraded", className: "bg-warning text-white" },
  unavailable: { label: "Unavailable", className: "bg-destructive text-white" },
};

const NAMES: Record<string, string> = {
  postgres: "Postgres",
  redis: "Redis",
  rabbitmq: "RabbitMQ",
};

export function HealthPanel() {
  const { data, isPending, isError } = useReadiness();

  return (
    <Card className="max-w-md">
      <CardHeader>
        <CardTitle>
          <h2>Backend health</h2>
        </CardTitle>
        <CardDescription>Refreshes every 5 seconds</CardDescription>
      </CardHeader>
      <CardContent aria-live="polite">
        {isPending ? (
          <p className="text-muted-foreground">Checking…</p>
        ) : isError ? (
          // Checked before `data`, so an old result is never shown as current.
          <p className="text-destructive">Can't reach the backend. Is it running?</p>
        ) : (
          <>
            <Badge className={OVERALL[data.status].className}>{OVERALL[data.status].label}</Badge>
            <ul className="mt-4 divide-y">
              {Object.entries(data.dependencies).map(([name, state]) => (
                <li key={name} className="flex justify-between py-2">
                  <span>{NAMES[name] ?? name}</span>
                  <span
                    className={cn(
                      "font-medium",
                      state === "up" ? "text-success" : "text-destructive",
                    )}
                  >
                    {state === "up" ? "Up" : "Down"}
                  </span>
                </li>
              ))}
            </ul>
          </>
        )}
      </CardContent>
    </Card>
  );
}
