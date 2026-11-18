import type { Config } from "tailwindcss";

const config: Config = {
  content: [
    "./src/pages/**/*.{js,ts,jsx,tsx,mdx}",
    "./src/components/**/*.{js,ts,jsx,tsx,mdx}",
    "./src/app/**/*.{js,ts,jsx,tsx,mdx}",
  ],
  theme: {
    extend: {
      colors: {
        obsidian: "#030712",
        abyssal: {
          950: "#030712",
          900: "#090f1f",
          850: "#0f172a",
          800: "#111827",
        },
        chronos: {
          cyan: "#22d3ee",
          violet: "#8b5cf6",
          emerald: "#34d399",
          amber: "#fbbf24",
          rose: "#f43f5e",
        },
      },
      fontFamily: {
        mono: [
          "ui-monospace",
          "SFMono-Regular",
          "Menlo",
          "Monaco",
          "Consolas",
          "Liberation Mono",
          "Courier New",
          "monospace",
        ],
      },
      boxShadow: {
        "glow-cyan": "0 0 20px rgba(34, 211, 238, 0.25)",
        "glow-violet": "0 0 20px rgba(139, 92, 246, 0.25)",
        "glow-emerald": "0 0 20px rgba(52, 211, 153, 0.25)",
        "glow-amber": "0 0 20px rgba(251, 191, 36, 0.25)",
        "glow-rose": "0 0 20px rgba(244, 63, 94, 0.25)",
      },
    },
  },
  plugins: [],
};

export default config;
