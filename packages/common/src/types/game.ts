export interface Vector3 {
  x: number;
  y: number;
  z: number;
}

export type Playstyle = "aggressive" | "cautious" | "looter" | "balanced";
export type Rarity = "common" | "uncommon" | "rare" | "epic" | "legendary";

export interface Item {
  itemId: string;
  itemType: string;
  rarity: Rarity;
  value: number;
}

export interface Zone {
  zoneId: string;
  name: string;
  position: Vector3;
  radius: number;
  lootDensity: number;
  dangerLevel: number;
  isExtractionPoint: boolean;
}

export interface MapConfig {
  mapId: string;
  name: string;
  zones: Zone[];
}

// Factory map configuration
export const FACTORY_MAP: MapConfig = {
  mapId: "factory",
  name: "Abandoned Factory",
  zones: [
    { zoneId: "spawn_a", name: "Spawn Alpha", position: { x: 0, y: 0, z: 0 }, radius: 50, lootDensity: 0.2, dangerLevel: 0.1, isExtractionPoint: false },
    { zoneId: "spawn_b", name: "Spawn Bravo", position: { x: 500, y: 0, z: 0 }, radius: 50, lootDensity: 0.2, dangerLevel: 0.1, isExtractionPoint: false },
    { zoneId: "warehouse", name: "Main Warehouse", position: { x: 250, y: 0, z: 100 }, radius: 80, lootDensity: 0.7, dangerLevel: 0.6, isExtractionPoint: false },
    { zoneId: "offices", name: "Office Block", position: { x: 150, y: 0, z: 200 }, radius: 60, lootDensity: 0.8, dangerLevel: 0.4, isExtractionPoint: false },
    { zoneId: "loading_dock", name: "Loading Dock", position: { x: 350, y: 0, z: 200 }, radius: 70, lootDensity: 0.5, dangerLevel: 0.5, isExtractionPoint: false },
    { zoneId: "basement", name: "Underground Storage", position: { x: 250, y: -20, z: 150 }, radius: 90, lootDensity: 0.9, dangerLevel: 0.8, isExtractionPoint: false },
    { zoneId: "extract_north", name: "North Extraction", position: { x: 250, y: 0, z: 300 }, radius: 40, lootDensity: 0.1, dangerLevel: 0.3, isExtractionPoint: true },
    { zoneId: "extract_south", name: "South Extraction", position: { x: 250, y: 0, z: -50 }, radius: 40, lootDensity: 0.1, dangerLevel: 0.3, isExtractionPoint: true },
  ],
};

// Loot table
export const LOOT_TABLE: Omit<Item, "itemId">[] = [
  { itemType: "medkit", rarity: "common", value: 500 },
  { itemType: "ammo_box", rarity: "common", value: 200 },
  { itemType: "armor_vest", rarity: "uncommon", value: 2000 },
  { itemType: "rifle_parts", rarity: "uncommon", value: 1500 },
  { itemType: "intel_folder", rarity: "rare", value: 5000 },
  { itemType: "gold_bar", rarity: "rare", value: 8000 },
  { itemType: "prototype_chip", rarity: "epic", value: 15000 },
  { itemType: "encryption_key", rarity: "epic", value: 20000 },
  { itemType: "experimental_serum", rarity: "legendary", value: 50000 },
  { itemType: "black_keycard", rarity: "legendary", value: 75000 },
];

export const WEAPONS = [
  "pistol",
  "smg",
  "assault_rifle",
  "shotgun",
  "sniper",
  "knife",
];
