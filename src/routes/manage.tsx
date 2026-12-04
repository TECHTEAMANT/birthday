import { createFileRoute } from "@tanstack/react-router";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { type ChangeEvent, type CSSProperties, type FormEvent, useState } from "react";
import { useServerFn } from "@tanstack/react-start";
import { contentQuery } from "@/lib/celebration";
import { addWishFn, createUpload, finishUpload } from "@/lib/celebration.functions";
import ThreeBalloons from "@/components/ThreeBalloons";
import garlandImg1 from "../../Images/WhatsApp Image 2026-12-04 at 2.02.04 PM.jpeg";
import garlandImg2 from "../../Images/WhatsApp Image 2026-12-04 at 2.02.04 PM (1).jpeg";
import garlandImg3 from "../../Images/WhatsApp Image 2026-12-04 at 2.02.04 PM (2).jpeg";
import garlandImg4 from "../../Images/WhatsApp Image 2026-12-04 at 2.02.04 PM (3).jpeg";

const GARLAND_PHOTOS = [
  { src: garlandImg1, tilt: -6 },
  { src: garlandImg2, tilt: 4 },
  { src: garlandImg3, tilt: -3 },
  { src: garlandImg4, tilt: 5 },
];

export const Route = createFileRoute("/manage")({
  head: () => ({
    meta: [
      { title: "Sakshi's Birthday | Accountsntax.com" },
      { name: "description", content: "Upload media and add wishes for Sakshi's birthday celebration." },
      { property: "og:title", content: "Sakshi's Birthday | Accountsntax.com" },
      { property: "og:description", content: "Upload media and add wishes for Sakshi's birthday celebration." },
      { property: "og:type", content: "website" },
      { name: "twitter:card", content: "summary" },
      { name: "robots", content: "noindex" },
    ],
  }),
  component: ManagePage,
});

function ManagePage() {
  const qc = useQueryClient();
  const { data } = useQuery(contentQuery);
  const content = data ?? { media: [], wishes: [] };
  const [name, setName] = useState("");
  const [message, setMessage] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [mediaThanks, setMediaThanks] = useState("");
  const [wishThanks, setWishThanks] = useState("");
  const saveWish = useServerFn(addWishFn);
  const startUpload = useServerFn(createUpload);
  const endUpload = useServerFn(finishUpload);
  const refresh = () => qc.invalidateQueries({ queryKey: contentQuery.queryKey });

  async function prepareFile(file: File): Promise<File> {
    if (file.type.startsWith("video/") || file.type === "image/gif") return file;

    let working: File = file;
    const isHeic = /image\/(heic|heif)/i.test(file.type) || /\.(heic|heif)$/i.test(file.name);
    if (isHeic) {
      const { default: heic2any } = await import("heic2any");
      const converted = await heic2any({ blob: file, toType: "image/jpeg", quality: 0.9 });
      const blob = Array.isArray(converted) ? converted[0] : converted;
      if (!blob) throw new Error("Could not convert HEIC image");
      const jpegName = /\.(heic|heif)$/i.test(file.name)
        ? file.name.replace(/\.(heic|heif)$/i, ".jpg")
        : `${file.name}.jpg`;
      working = new File([blob], jpegName, { type: "image/jpeg" });
    }

    // Resize/compress large photos to max 1920px JPEG for fast projector loading
    try {
      const bitmap = await createImageBitmap(working);
      const maxDim = 1920;
      const scale = Math.min(1, maxDim / Math.max(bitmap.width, bitmap.height));
      if (scale === 1 && working.size <= 600_000) {
        bitmap.close();
        return working;
      }
      const canvas = document.createElement("canvas");
      canvas.width = Math.round(bitmap.width * scale);
      canvas.height = Math.round(bitmap.height * scale);
      const ctx = canvas.getContext("2d");
      if (!ctx) {
        bitmap.close();
        return working;
      }
      ctx.drawImage(bitmap, 0, 0, canvas.width, canvas.height);
      bitmap.close();
      const compressed = await new Promise<Blob | null>((resolve) =>
        canvas.toBlob(resolve, "image/jpeg", 0.85),
      );
      if (!compressed || compressed.size >= working.size) return working;
      const jpgName = working.name.replace(/\.[a-z0-9]+$/i, "") + ".jpg";
      return new File([compressed], jpgName, { type: "image/jpeg" });
    } catch {
      return working;
    }
  }

  async function onMedia(event: ChangeEvent<HTMLInputElement>) {
    const files = Array.from(event.target.files || []).filter(
      (f) => f.type.startsWith("image/") || f.type.startsWith("video/") || /\.(heic|heif)$/i.test(f.name),
    );
    if (!files.length) return;
    setBusy(true);
    setError("");
    setMediaThanks("");
    try {
      for (const rawFile of files) {
        const f = await prepareFile(rawFile);
        const { path, uploadUrl } = await startUpload({ data: { name: f.name.slice(0, 300), contentType: f.type } });
        if (!uploadUrl || !/^https?:\/\//i.test(uploadUrl)) {
          throw new Error(`Invalid uploadUrl from server: ${String(uploadUrl)}`);
        }
        const up = await fetch(uploadUrl, {
          method: "PUT",
          headers: {
            "x-ms-blob-type": "BlockBlob",
            "Content-Type": f.type,
          },
          body: f,
        });
        if (!up.ok) throw new Error(`Azure upload failed (${up.status})`);
        await endUpload({ data: { path, name: f.name.slice(0, 300), type: f.type.startsWith("video/") ? "video" : "image" } });
      }
      setMediaThanks(
        files.length === 1
          ? "Thank you for uploading! Your photo/video has been added."
          : `Thank you for uploading! ${files.length} files have been added.`,
      );
    } catch (err) {
      console.error("Media upload failed:", err);
      const detail = err instanceof Error ? err.message : "";
      setError(detail ? `Upload failed: ${detail}` : "Some files could not be uploaded. Please try again.");
    }
    setBusy(false);
    event.target.value = "";
    refresh();
  }

  async function onWish(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!name.trim() || !message.trim()) return;
    setError("");
    setWishThanks("");
    try {
      await saveWish({ data: { name: name.trim(), message: message.trim() } });
      setName("");
      setMessage("");
      setWishThanks("Thank you for your birthday wish!");
    } catch {
      setError("The wish could not be saved. Please try again.");
    }
    refresh();
  }

  return (
    <main className="manage-page">
      <ThreeBalloons restrained />
      <div className="photo-garland" aria-hidden="true">
        <svg className="garland-rope" viewBox="0 0 1200 60" preserveAspectRatio="none">
          <path
            d="M0,12 Q600,48 1200,12"
            fill="none"
            stroke="rgba(216,177,90,0.7)"
            strokeWidth="3.5"
            strokeDasharray="7 3"
          />
        </svg>
        <div className="garland-frames">
          {GARLAND_PHOTOS.map((photo, i) => (
            <div
              key={i}
              className="garland-polaroid"
              style={{ "--tilt": `${photo.tilt}deg` } as CSSProperties}
            >
              <span className="garland-pin" />
              <img className="garland-photo" src={photo.src} alt="" />
            </div>
          ))}
        </div>
      </div>
      <header className="manage-header">
        <p className="eyebrow">Accountsntax.com</p>
        <h1>Sakshi&apos;s Birthday</h1>
      </header>
      <section className="manage-grid">
        <div className="manage-card">
          <h2>Images and videos</h2>
          <p className="manage-hint">Select one or multiple images and videos at once. The projector will show one item at a time.</p>
          <label className="upload-button">
            {busy ? "Uploading files…" : "Choose media"}
            <input type="file" accept="image/*,video/*" multiple onChange={onMedia} disabled={busy} />
          </label>
          {mediaThanks && (
            <p className="manage-hint" role="status" style={{ marginTop: "0.75rem", color: "#d4af37" }}>
              {mediaThanks}
            </p>
          )}
        </div>
        <div className="manage-card">
          <h2>Add a wish</h2>
          <form className="wish-form" onSubmit={onWish}>
            <label>
              Name
              <input value={name} maxLength={120} onChange={(e) => setName(e.target.value)} required />
            </label>
            <label>
              Birthday wish
              <textarea value={message} maxLength={2000} onChange={(e) => setMessage(e.target.value)} rows={5} required />
            </label>
            <button type="submit">Publish wish</button>
          </form>
          {wishThanks && (
            <p className="manage-hint" role="status" style={{ marginTop: "0.75rem", color: "#d4af37" }}>
              {wishThanks}
            </p>
          )}
          <div className="manage-wishes">
            {content.wishes.map((wish) => (
              <p key={wish.id}>
                <strong>{wish.name}</strong>: {wish.message}
              </p>
            ))}
          </div>
        </div>
      </section>
      {error && (
        <p className="storage-warning" role="alert">
          {error}
        </p>
      )}
    </main>
  );
}
