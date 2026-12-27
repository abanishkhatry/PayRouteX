# PayRouteX frontend

React, TypeScript, Vite and Tailwind. Setup and everyday commands are in the
[root README](../README.md).

- `/`: the Global Coffee storefront (placeholder).
- `/admin`: the operator dashboard, showing live backend health.

The dev server passes `/api` and `/health` calls to the backend at `http://127.0.0.1:8010`.
Set `BACKEND_URL` to use another address. In the container, nginx serves the built files and does
the same forwarding (`nginx.conf`).

Add a shadcn/ui component with `npx shadcn add <name>`; it is copied into `src/components/ui`.
TypeScript stays on 6.0 until typescript-eslint supports 7.
