import { createRequire } from "node:module";

const require = createRequire(import.meta.url);
const mod = require("./index.cjs");

export const DimeDB = mod.DimeDB;
export const uuidv7 = mod.uuidv7;
export default mod;
