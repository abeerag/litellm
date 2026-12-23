import type { components } from "@/lib/http/schema";

type Schemas = components["schemas"];

export type Registration = Schemas["Registration"];
export type Source = Schemas["DiscoverySourceHealth"];
export type Health = Schemas["DiscoveryStatus"];
export type DiscoveredAgent = Schemas["DiscoveredAgent"];
export type Inventory = Schemas["DiscoveryInventory"];
export type SyncQueued = Schemas["DiscoverySyncQueued"];
