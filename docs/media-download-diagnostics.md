# Media download diagnostics

Sticker WebP is converted to PNG for existing consumers; the downloaded byte count must be compared with the original WhatsApp file length, not the transformed PNG output. Logs now distinguish downloaded and output bytes. Associated child media uses the existing five-minute download context and records the original file length. Storage success logs no longer include the media URL. This does not change the existing sticker format or establish animated sticker support.

Qualification: receive static and animated stickers and associated media in a test instance; check that a conversion does not cause a false size warning, genuine discrepancies still warn, and the Portal and Athlete Hub can display the output. Verify timeout behavior and signed storage URLs are not logged on success.
