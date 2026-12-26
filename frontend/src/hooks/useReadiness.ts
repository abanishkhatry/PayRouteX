import { useQuery } from "@tanstack/react-query";

import { fetchReadiness } from "@/services/health";

/** Backend health, refreshed every 5 seconds while the tab is visible. */
export function useReadiness() {
  return useQuery({
    queryKey: ["readiness"],
    queryFn: ({ signal }) => fetchReadiness(signal),
    refetchInterval: 5_000,
    // The next refresh is the retry, so a stopped backend shows up straight away.
    retry: false,
  });
}
