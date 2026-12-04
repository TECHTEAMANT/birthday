import { createFileRoute } from "@tanstack/react-router";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { type ChangeEvent, type FormEvent, useState } from "react";
import { useServerFn } from "@tanstack/react-start";
import { contentQuery } from "@/lib/celebration";
import { addWishFn, createUpload, finishUpload } from "@/lib/celebration.functions";

export const Route = createFileRoute("/manage")({
  head: () => ({
    meta: [
      { title: "Celebration setup | Accountsntax.com" },
      { name: "description", content: "Upload media and add wishes for Sakshi's birthday presentation." },
      { property: "og:title", content: "Celebration setup | Accountsntax.com" },
      { property: "og:description", content: "Upload media and add wishes for Sakshi's birthday presentation." },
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

  async function onMedia(event: ChangeEvent<HTMLInputElement>) {
    const files = Array.from(event.target.files || []).filter((f) => f.type.startsWith("image/") || f.type.startsWith("video/"));
    if (!files.length) return;
    setBusy(true);
    setError("");
    setMediaThanks("");
    try {
      for (const f of files) {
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
      <header className="manage-header">
        <p className="eyebrow">Accountsntax.com</p>
        <h1>Birthday celebration setup</h1>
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
