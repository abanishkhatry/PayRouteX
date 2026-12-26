import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen } from "@testing-library/react";
import { AxiosError } from "axios";
import { MemoryRouter } from "react-router";
import { beforeEach, expect, test, vi } from "vitest";

import { App } from "@/App";
import { api } from "@/services/api";
import type { Readiness } from "@/types/health";

// Replaces only the network, so the real service, hook and components are all tested.
const network = vi.fn();
api.defaults.adapter = async (config) => {
  const { status, data } = network(config.url) as { status: number; data: unknown };
  const response = { status, data, statusText: "", headers: {}, config };
  if (!config.validateStatus?.(status)) {
    throw new AxiosError("Request failed", undefined, config, null, response);
  }
  return response;
};

beforeEach(() => network.mockReset());

function open(path: string) {
  render(
    <QueryClientProvider client={new QueryClient()}>
      <MemoryRouter initialEntries={[path]}>
        <App />
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

function reply(status: number, data: Readiness | string) {
  network.mockReturnValue({ status, data });
}

test("storefront opens without calling the backend", () => {
  open("/");
  expect(screen.getByRole("heading", { name: "Coffee from New York City" })).toBeVisible();
  expect(network).not.toHaveBeenCalled();
});

test("unknown address shows page not found", () => {
  open("/nope");
  expect(screen.getByRole("heading", { name: "Page not found" })).toBeVisible();
});

test("admin shows every service as up", async () => {
  reply(200, { status: "ok", dependencies: { postgres: "up", redis: "up", rabbitmq: "up" } });
  open("/admin");
  expect(await screen.findByText("All systems up")).toBeVisible();
  expect(screen.getAllByText("Up")).toHaveLength(3);
  expect(network).toHaveBeenCalledWith("/health/ready");
});

test("admin shows which service is down when degraded", async () => {
  reply(200, { status: "degraded", dependencies: { postgres: "up", redis: "down" } });
  open("/admin");
  expect(await screen.findByText("Degraded")).toBeVisible();
  expect(screen.getByText("Redis").closest("li")).toHaveTextContent("Down");
});

test("a 503 is shown as unavailable, not as an unreachable backend", async () => {
  reply(503, { status: "unavailable", dependencies: { postgres: "down" } });
  open("/admin");
  expect(await screen.findByText("Unavailable")).toBeVisible();
});

test("a backend that can't be reached says so", async () => {
  reply(502, "");
  open("/admin");
  expect(await screen.findByText(/Can't reach the backend/)).toBeVisible();
});
