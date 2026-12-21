import type { AuthProvider } from "ra-core";

/**
 * Tailscale-trusted local operator auth provider.
 * The CRM binds strictly to 127.0.0.1:8787 and is exposed only over Tailscale serve.
 */
export const localAuthProvider: AuthProvider = {
  login: async () => Promise.resolve(),
  logout: async () => Promise.resolve(),
  checkError: async () => Promise.resolve(),
  checkAuth: async () => Promise.resolve(),
  getPermissions: async () => Promise.resolve("admin"),
  getIdentity: async () =>
    Promise.resolve({
      id: "brett-owner",
      fullName: "Brett Schick",
      email: "brett@premiumpin.com",
    }),
};
