import axios from "axios";

/** Every backend call goes through this client. */
export const api = axios.create({ timeout: 10_000 });
