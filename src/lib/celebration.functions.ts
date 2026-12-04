import { createServerFn } from "@tanstack/react-start";
import { z } from "zod";
import {
  createReadSasUrl,
  createUploadSasUrl,
  deleteJsonBlob,
  deleteMediaBlob,
  listJsonBlobs,
  listMediaBlobNames,
  putJsonBlob,
  readJsonBlob,
} from "./celebration.server";

type MediaRecord = {
  id: string;
  type: "image" | "video";
  path: string;
  name: string;
  createdAt: string;
};

type WishRecord = {
  id: string;
  name: string;
  message: string;
  createdAt: string;
};

export const getContent = createServerFn({ method: "GET" }).handler(async () => {
  const [mediaRows, wishRows, existingMedia] = await Promise.all([
    listJsonBlobs<MediaRecord>("media/"),
    listJsonBlobs<WishRecord>("wishes/"),
    listMediaBlobNames(),
  ]);

  const validMedia = mediaRows.filter((r) => existingMedia.has(r.path));
  validMedia.sort((a, b) => a.createdAt.localeCompare(b.createdAt));
  wishRows.sort((a, b) => a.createdAt.localeCompare(b.createdAt));

  const signedUrls = await Promise.all(validMedia.map((row) => createReadSasUrl(row.path)));

  return {
    media: validMedia.map((r, i) => ({
      id: r.id,
      type: (r.type === "video" ? "video" : "image") as "image" | "video",
      path: r.path,
      name: r.name,
      src: signedUrls[i] ?? "",
    })),
    wishes: wishRows.map((w) => ({
      id: w.id,
      name: w.name,
      message: w.message,
    })),
  };
});

export const addWishFn = createServerFn({ method: "POST" })
  .inputValidator((d) =>
    z.object({ name: z.string().trim().min(1).max(120), message: z.string().trim().min(1).max(2000) }).parse(d),
  )
  .handler(async ({ data }) => {
    const id = crypto.randomUUID();
    const record: WishRecord = {
      id,
      name: data.name,
      message: data.message,
      createdAt: new Date().toISOString(),
    };
    await putJsonBlob(`wishes/${id}.json`, record);
    return { ok: true };
  });

export const createUpload = createServerFn({ method: "POST" })
  .inputValidator((d) =>
    z.object({ name: z.string().min(1).max(300), contentType: z.string().regex(/^(image|video)\//) }).parse(d),
  )
  .handler(async ({ data }) => {
    const ext = (data.name.split(".").pop() ?? "bin").replace(/[^a-z0-9]/gi, "").slice(0, 8) || "bin";
    const path = `${crypto.randomUUID()}.${ext}`;
    const uploadUrl = await createUploadSasUrl(path);
    return { path, uploadUrl };
  });

export const finishUpload = createServerFn({ method: "POST" })
  .inputValidator((d) =>
    z
      .object({
        path: z.string().regex(/^[0-9a-f-]{36}\.[a-z0-9]{1,8}$/i),
        name: z.string().min(1).max(300),
        type: z.enum(["image", "video"]),
      })
      .parse(d),
  )
  .handler(async ({ data }) => {
    const id = crypto.randomUUID();
    const record: MediaRecord = {
      id,
      type: data.type,
      path: data.path,
      name: data.name,
      createdAt: new Date().toISOString(),
    };
    await putJsonBlob(`media/${id}.json`, record);
    return { ok: true };
  });

export const removeMediaFn = createServerFn({ method: "POST" })
  .inputValidator((d) => z.object({ id: z.string().uuid() }).parse(d))
  .handler(async ({ data }) => {
    const key = `media/${data.id}.json`;
    const row = await readJsonBlob<MediaRecord>(key);
    await deleteJsonBlob(key);
    if (row?.path) {
      await deleteMediaBlob(row.path);
    }
    return { ok: true };
  });
