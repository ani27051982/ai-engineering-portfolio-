// Author: Animesh Kumar Dubey

/**
 * Synthetic catalog of a fictional outdoor gear shop, "Larkspur Trail Supply".
 * Prices are in cents. Read-only reference data shared by every service.
 */
export interface Product {
  sku: string;
  name: string;
  priceCents: number;
  initialStock: number;
  /** SKUs the shop accepts as substitutes for this one. */
  substitutes: string[];
}

export const CATALOG: readonly Product[] = [
  { sku: "TENT-2P", name: "Two-person trail tent", priceCents: 18900, initialStock: 10, substitutes: [] },
  { sku: "BAG-20F", name: "20F down sleeping bag", priceCents: 14900, initialStock: 8, substitutes: [] },
  { sku: "STOVE-MINI", name: "Mini canister stove", priceCents: 4900, initialStock: 2, substitutes: [] },
  { sku: "LAMP-150", name: "150 lumen headlamp", priceCents: 2900, initialStock: 0, substitutes: ["LAMP-300"] },
  { sku: "LAMP-300", name: "300 lumen headlamp", priceCents: 3900, initialStock: 20, substitutes: [] },
  { sku: "BOTTLE-1L", name: "One litre water bottle", priceCents: 1900, initialStock: 50, substitutes: [] },
  { sku: "JACKET-M", name: "Rain jacket, size M", priceCents: 12900, initialStock: 5, substitutes: ["JACKET-L"] },
  { sku: "JACKET-L", name: "Rain jacket, size L", priceCents: 12900, initialStock: 3, substitutes: [] },
  { sku: "PACK-45", name: "45 litre backpack", priceCents: 21900, initialStock: 0, substitutes: ["PACK-55"] },
  { sku: "PACK-55", name: "55 litre backpack", priceCents: 26900, initialStock: 2, substitutes: [] },
];

const BY_SKU = new Map(CATALOG.map((p) => [p.sku, p]));

export function findProduct(sku: string): Product | undefined {
  return BY_SKU.get(sku);
}

export function product(sku: string): Product {
  const found = BY_SKU.get(sku);
  if (!found) throw new Error(`unknown sku ${sku}`);
  return found;
}
