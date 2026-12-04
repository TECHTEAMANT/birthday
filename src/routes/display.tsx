import { createFileRoute } from "@tanstack/react-router";
import { useQuery } from "@tanstack/react-query";
import { useEffect, useRef, useState } from "react";
import { contentQuery, demoContent } from "@/lib/celebration";
import ThreeBalloons from "@/components/ThreeBalloons";

export const Route = createFileRoute("/display")({
  head: () => ({
    meta: [
      { title: "Happy Birthday, Sakshi Garg! | Accountsntax.com" },
      { name: "description", content: "Projector display for Sakshi Garg's birthday celebration." },
      { property: "og:title", content: "Happy Birthday, Sakshi Garg! | Accountsntax.com" },
      { property: "og:description", content: "Projector display for Sakshi Garg's birthday celebration." },
      { property: "og:type", content: "website" },
      { name: "twitter:card", content: "summary_large_image" },
    ],
  }),
  component: DisplayPage,
});

function DisplayPage() {
  const { data } = useQuery(contentQuery);
  const empty = data && data.media.length === 0 && data.wishes.length === 0;
  const content = data ? (empty ? demoContent : data) : { media: [], wishes: [] };
  const [active, setActive] = useState(0);
  const known = useRef<Set<string>>(new Set());

  useEffect(() => {
    const media = content.media;
    const newIndex = media.findIndex((m) => !known.current.has(m.id));
    if (newIndex >= 0 && known.current.size > 0) setActive(newIndex);
    else setActive((c) => (media.length ? Math.min(c, media.length - 1) : 0));
    known.current = new Set(media.map((m) => m.id));
  }, [content.media]);

  useEffect(() => {
    if (content.media.length < 2) return;
    const t = window.setInterval(() => setActive((c) => (c + 1) % content.media.length), 7000);
    return () => window.clearInterval(t);
  }, [content.media.length]);

  const item = content.media[active];
  const runSeconds = Math.max(
    28,
    Math.round(content.wishes.reduce((s, w) => s + w.message.length + w.name.length + 8, 0) * 0.26),
  );
  const oneLiners = content.wishes.filter((w) => w.message.length <= 90);
  const credit = item ? (item.id.startsWith("demo-") ? "Accountsntax.com Team" : prettyName(item.name)) : "";
  return <main className="display-page"><ThreeBalloons restrained /><div className="bunting" aria-hidden="true">{Array.from({ length: 24 }, (_, i) => <span key={i} />)}</div><div className="display-brand">Accountsntax.com presents</div><section className="display-hero"><p className="eyebrow">Accountsntax.com</p><h1>Happy Birthday,<br />Sakshi Garg!</h1><p className="display-subtitle">Celebrating vision, leadership, and you.</p><ul className="display-traits" aria-label="Celebrating"><li>✨ Visionary</li><li>💖 Kind heart</li><li>🌟 Inspiring leader</li><li>🎯 Driven</li></ul><p className="display-note">Today we celebrate the person who makes every day at Accountsntax.com brighter. Here’s to another year of joy, growth and big wins!</p></section><section className="display-media" aria-label="Birthday slideshow">{item ? <div className="smart-frame" key={item.id}>{item.type === "video" ? <><video className="smart-blur" src={item.src} autoPlay muted loop playsInline aria-hidden="true" /><video className="smart-main" src={item.src} autoPlay muted loop playsInline /></> : <><img className="smart-blur" src={item.src} alt="" aria-hidden="true" /><img className="smart-main kenburns" src={item.src} alt={`Birthday memory ${active + 1}`} /></>}<span className="display-credit">📷 {credit}</span>{content.media.length > 1 && <span className="display-progress" aria-hidden="true" />}</div> : <div className="media-placeholder"><div className="placeholder-polaroid"><span>🎈</span><p>Memories coming soon</p></div><p className="placeholder-hint">Photos and videos shared for Sakshi will appear here</p></div>}<span className="display-counter">{content.media.length ? `${active + 1} / ${content.media.length}` : "Ready for memories"}</span></section>{content.wishes.length > 0 && <section className="display-wish" aria-label="Wishes for Sakshi"><div className="wish-marquee"><div className="wish-run" style={{ animationDuration: `${runSeconds}s` }}><div className="wish-group">{content.wishes.map((w) => <span key={w.id}><em>“{w.message}”</em><b>{w.name}</b></span>)}</div><div className="wish-group" aria-hidden="true">{content.wishes.map((w) => <span key={`b-${w.id}`}><em>“{w.message}”</em><b>{w.name}</b></span>)}</div></div></div></section>}{oneLiners.length > 0 && <div className="display-ticker" aria-hidden="true"><div className="ticker-track">{[...oneLiners, ...oneLiners].map((w, i) => <span key={i}>💖 {w.message} <em>— {w.name}</em></span>)}</div></div>}<footer className="display-footer">With warm wishes from the Accountsntax.com team</footer></main>;
}

function prettyName(name: string) {
  return name.replace(/\.[a-z0-9]+$/i, "").replace(/[-_]+/g, " ").slice(0, 32) || "Shared memory";
}
