# Forkstep Brand Guide

Production brand assets for **forkstep** using the **Stepped F-Fork** symbol (Concept B) and **Chrono Teal** palette. All SVGs use pure flat vector `<path>` geometry with **zero live `<text>`**, zero gradients, zero filters, and zero embedded rasters. The `"forkstep"` wordmark is optically kerned and outlined from **Sora Bold** (SIL Open Font License 1.1).

## Directory Map

| Path | Contents |
| :--- | :--- |
| `symbol/{svg,png}/` | Standalone mark (`color`, `color-dark`, `color-tile`, `mono-teal`, `black`, `white`). PNGs: `256`, `512`, `1024` px. |
| `lockup/{svg,png}/` | Horizontal symbol + outlined wordmark in all 6 variants. PNGs: `600`, `1200`, `2400` px wide. |
| `wordmark/{svg,png}/` | Standalone outlined `"forkstep"` wordmark (`color`, `color-dark`, `mono-teal`, `black`, `white`). PNGs: `1200` px wide. |
| `favicon-pack/` | Adaptive `favicon.svg`, static light/dark SVGs, `favicon.ico` (16/32/48), `favicon-{16,32,48}.png`, `apple-touch-icon.png` (180×180), `icon-{192,512}.png`, `maskable-512.png` (50% safe zone), `site.webmanifest`, `head-snippet.html`. |
| `app-icon/{svg,png}/` | Rounded-square app icons (`512`, `1024` px) and circle-safe avatars (`512` px). |
| `social/` | `og-dark.png` & `og-light.png` (`1280×640`) for GitHub Social Preview / Open Graph. |
| `preview/` | `brand-sheet.png` contact sheet & interactive `presentation-board.html`. |

## Colour Tokens (Chrono Teal)

| Role | Name | HEX | RGB | CMYK (approx.) | Pantone (approx.) | Use |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| Primary (Light) | **Petrol Ink** | `#0F2B30` | `15, 43, 48` | `69, 10, 0, 81` | `5463 C` | `F` spine on light surfaces, wordmark, headings |
| Accent (Light) | **Chrono Teal** | `#0D9488` | `13, 148, 136` | `91, 0, 8, 42` | `3272 C` | Restore loop on light surfaces, mono mark, vibrant tile |
| Primary (Dark) | **Ice Mist** | `#ECFEFF` | `236, 254, 255` | `7, 0, 0, 0` | `656 C` | `F` spine on dark surfaces, dark wordmark |
| Accent (Dark) | **Electric Mint** | `#2DD4BF` | `45, 212, 191` | `79, 0, 10, 17` | `3255 C` | Restore loop on dark surfaces, dark UI links |
| Deep Tile | **Deep Abyss** | `#0B2226` | `11, 34, 38` | `71, 11, 0, 85` | `546 C` | App icon / maskable / tile container background |

*(Pantone and CMYK values are approximations — verify against a physical swatch book before commercial print.)*

## Surface Rules, Clear Space & Minimum Sizes

- **Light backgrounds (`#FFFFFF`, `#F7FAFA`, warm paper):** use `color`, `mono-teal`, or `black`.
- **Dark backgrounds (`#0D1117`, `#0A1B1E`, `#000000`):** use `color-dark` or `white`.
- **Vibrant teal surface (`#0D9488`):** always use pure `white`.
- **Clear space:** maintain at least `0.5×` the symbol width around every side of the symbol or lockup.
- **Minimum sizes:** `16 px` for the standalone symbol (`favicon.svg` / `favicon-16x16.png`); `96 px` wide for horizontal lockups.

## Favicon Installation

Paste `favicon-pack/head-snippet.html` into your `<head>`:

```html
<link rel="icon" href="/favicon.ico" sizes="32x32">
<link rel="icon" href="/favicon.svg" type="image/svg+xml">
<link rel="apple-touch-icon" href="/apple-touch-icon.png">
<link rel="manifest" href="/site.webmanifest">
<meta name="theme-color" content="#0B2226" media="(prefers-color-scheme: dark)">
<meta name="theme-color" content="#F7FAFA" media="(prefers-color-scheme: light)">
```

## GitHub Social Preview (1-Step Upload)

1. Open your repository on GitHub → **Settings** → **General** → **Social preview** → **Edit** → **Upload an image…**
2. Select `branding-pack/social/og-dark.png` (recommended) or `branding-pack/social/og-light.png`.
