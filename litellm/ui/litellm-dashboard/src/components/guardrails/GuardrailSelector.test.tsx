import { render, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import * as networking from "../networking";
import GuardrailSelector from "./GuardrailSelector";

vi.mock("../networking");
const rolesEnabled = vi.hoisted(() => ({ value: false }));
vi.mock("@/app/(dashboard)/hooks/uiSettings/useRolesEnabled", () => ({
  useRolesEnabled: () => rolesEnabled.value,
}));

Object.defineProperty(window, "matchMedia", {
  writable: true,
  value: vi.fn().mockImplementation((query) => ({
    matches: false,
    media: query,
    onchange: null,
    addListener: vi.fn(),
    removeListener: vi.fn(),
    addEventListener: vi.fn(),
    removeEventListener: vi.fn(),
    dispatchEvent: vi.fn(),
  })),
});

describe("GuardrailSelector", () => {
  const mockAccessToken = "test-token";
  const mockOnChange = vi.fn();

  beforeEach(() => {
    vi.clearAllMocks();
    rolesEnabled.value = false;
  });

  it("should load guardrails from API when component mounts", async () => {
    /**
     * Tests that the selector fetches guardrails from the API on mount.
     * This validates the core data loading functionality.
     */
    const mockGuardrails = [
      {
        guardrail_name: "pii-guard",
        litellm_params: { guardrail: "presidio", mode: "pre_call", default_on: false },
      },
      {
        guardrail_name: "content-filter",
        litellm_params: { guardrail: "lakera", mode: "post_call", default_on: true },
      },
    ];

    vi.mocked(networking.getGuardrailsList).mockResolvedValue({
      guardrails: mockGuardrails,
    });

    render(<GuardrailSelector accessToken={mockAccessToken} onChange={mockOnChange} value={[]} />);

    // Verify API was called with correct token
    await waitFor(() => {
      expect(networking.getGuardrailsList).toHaveBeenCalledWith(mockAccessToken, false);
    });
  });

  it("asks only for guardrails the person can run while roles are on", async () => {
    rolesEnabled.value = true;
    vi.mocked(networking.getGuardrailsList).mockResolvedValue({ guardrails: [] });

    render(<GuardrailSelector accessToken={mockAccessToken} onChange={mockOnChange} value={[]} />);

    await waitFor(() => expect(networking.getGuardrailsList).toHaveBeenCalledWith(mockAccessToken, true));
  });
});
