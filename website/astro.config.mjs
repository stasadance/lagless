// @ts-check
import { defineConfig } from "astro/config";
import starlight from "@astrojs/starlight";

// Served from GitHub Pages at https://stasadance.github.io/lagless/
export default defineConfig({
    site: "https://stasadance.github.io",
    base: "/lagless",
    trailingSlash: "always",
    integrations: [
        starlight({
            title: "lagless",
            description:
                "Low-latency WebRTC data channels for real-time games, in Rust for Node.js. No ping spikes under packet loss.",
            logo: {
                light: "./src/assets/logo-light.svg",
                dark: "./src/assets/logo-dark.svg",
                replacesTitle: true,
            },
            favicon: "/favicon.svg",
            head: [
                ...[
                    ["property", "og:image", "https://stasadance.github.io/lagless/og.png"],
                    ["property", "og:image:width", "1200"],
                    ["property", "og:image:height", "630"],
                    ["property", "og:image:alt", "lagless: ping 214 ms vs 12.6 s for classic SCTP at 5% packet loss"],
                    ["name", "twitter:image", "https://stasadance.github.io/lagless/og.png"],
                    ["name", "theme-color", "#1238c4"],
                ].map(([k, v, content]) => ({ tag: "meta", attrs: { [k]: v, content } })),
                { tag: "link", attrs: { rel: "apple-touch-icon", href: "/lagless/apple-touch-icon.png" } },
                {
                    tag: "link",
                    attrs: {
                        rel: "stylesheet",
                        href: "https://fonts.googleapis.com/css2?family=Archivo:wght@500;800&family=IBM+Plex+Mono:wght@400;600&family=IBM+Plex+Sans:wght@400;600&display=swap",
                    },
                },
            ],
            social: [
                { icon: "github", label: "GitHub", href: "https://github.com/stasadance/lagless" },
            ],
            customCss: ["./src/styles/theme.css"],
            sidebar: [
                { label: "Getting started", items: ["docs", "docs/why", "docs/build"] },
                { label: "Reference", items: ["docs/api", "docs/how-it-works"] },
                { label: "Guides", items: ["docs/netcode"] },
                { label: "Results", items: ["docs/benchmarks"] },
            ],
        }),
    ],
});
