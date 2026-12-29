// crypto.randomUUID only exists on https pages and on localhost. On two laptops the page
// comes from http://192.168..., so we make our own 128 random bits.
export function newId() {
  const bytes = crypto.getRandomValues(new Uint8Array(16));
  return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
}
