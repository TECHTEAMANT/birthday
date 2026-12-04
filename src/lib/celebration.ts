import { queryOptions } from "@tanstack/react-query";
import { getContent } from "./celebration.functions";
import balloons from "@/assets/birthday-balloons.jpg.asset.json";
import lights from "@/assets/celebration-lights.jpg.asset.json";
import party from "@/assets/birthday-party.jpg.asset.json";

export type MediaItem = { id: string; type: "image" | "video"; src: string; name: string; path: string };
export type Wish = { id: string; name: string; message: string };
export type CelebrationContent = { media: MediaItem[]; wishes: Wish[] };

export const BUCKET = "celebration-media";

export const demoContent: CelebrationContent = {
  media: [
    { id: "demo-balloons", type: "image", src: balloons.url, name: "Demo birthday balloons", path: "" },
    { id: "demo-lights", type: "image", src: lights.url, name: "Demo celebration lights", path: "" },
    { id: "demo-party", type: "image", src: party.url, name: "Demo birthday party", path: "" },
  ],
  wishes: [
    { id: "demo-wish-1", name: "Accountsntax.com Team", message: "Wishing you a wonderful birthday filled with happiness, success, and beautiful moments!" },
    { id: "demo-wish-2", name: "Your Team", message: "Happy Birthday, Sakshi! Thank you for inspiring us every day." },
  ],
};

export const contentQuery = queryOptions({
  queryKey: ["celebration-content"],
  queryFn: () => getContent(),
  refetchInterval: 3000,
  // Signed URLs change on each fetch; keep previous data stable for rendering.
  structuralSharing: (old, next) => {
    const o = old as CelebrationContent | undefined;
    const n = next as CelebrationContent;
    if (!o) return n;
    const byId = new Map(o.media.map((x) => [x.id, x]));
    return { ...n, media: n.media.map((x) => byId.get(x.id) ?? x) };
  },
});

