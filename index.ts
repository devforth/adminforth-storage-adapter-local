import fs from "fs/promises";
import path from "path";
import AdminForth, { StorageAdapter, afLogger } from "adminforth";
import crypto from "crypto";
import { createWriteStream } from 'fs';
import { Level } from 'level';
import { Express } from "express";

declare global {
  var adminforth: AdminForth;
}

interface StorageLocalFilesystemOptions {
  fileSystemFolder: string; // folder where files will be stored
  mode?: "public" | "private"; // public if all files should be accessible from the web, private only if could be accessed by temporary presigned links
  signingSecret: string; // secret used to generate presigned URLs
  adminServeBaseUrl?: string; // base URL for serving files e.g. static/uploads. If not defined will be generated automatically
    // please note that is adminforth base URL is set, files will be available on `${adminforth.config.baseUrl}/${adminServeBaseUrl}/{key}`
}

export default class AdminForthStorageAdapterLocalFilesystem implements StorageAdapter {
  static registredPrexises: string[] = [];

  private options: StorageLocalFilesystemOptions;
  private expressBase: string;
  private adminforthSlashedPrefix: string; // slashed prefix of the base URL

  private stores: { metadata: Level; candidatesForDeletion: Level };
  private lastOpenTry = new Map<Level, number>();

  constructor(options: StorageLocalFilesystemOptions) {
    this.options = options;
    if (!this.options.mode) {
      this.options.mode = "private";
    }
  }

  private get metadataDb(): Level {
    return this.reopenIfClosed(this.stores.metadata);
  }

  private get candidatesForDeletionDb(): Level {
    return this.reopenIfClosed(this.stores.candidatesForDeletion);
  }

  // a store can be open in one process only, so it stays closed when the app starts while its old version still runs.
  // One try in 5 seconds at most: the level package does not free the memory of a failed one
  private reopenIfClosed(db: Level): Level {
    if (db.status === 'closed' && Date.now() - (this.lastOpenTry.get(db) ?? 0) > 5000) {
      this.lastOpenTry.set(db, Date.now());
      db.open().catch(() => {}); // the next call to the store waits for it and throws when it fails
    }
    return db;
  }

  presignUrl(urlPath: string, expiresIn: number, payload: Record<string, string> = {}): string {
    const expires = Math.floor(Date.now() / 1000) + expiresIn;

    const params = new URLSearchParams({
      ...payload,
      expires: expires.toString(),
      signature: this.sign(urlPath, expires, payload),
    });
    return `${this.encodeUrlPath(urlPath)}?${params.toString()}`;
  }

  // only the characters which change the meaning of a URL: the other addresses stay as they were
  encodeUrlPath(urlPath: string): string {
    return urlPath.replace(/[%?#\\]/g, (char) => encodeURIComponent(char));
  }

  sign(urlPath: string, expires: number, payload: Record<string, string> = {}): string {
    const hmac = crypto.createHmac("sha256", this.options.signingSecret);
    hmac.update(urlPath);
    hmac.update(expires.toString());
    hmac.update(JSON.stringify(payload));
    return hmac.digest("hex");
  }

  signaturesMatch(signature: string, expectedSignature: string): boolean {
    const signatureBuffer = Buffer.from(signature, "hex");
    const expectedSignatureBuffer = Buffer.from(expectedSignature, "hex");

    return signatureBuffer.length === expectedSignatureBuffer.length
      && crypto.timingSafeEqual(signatureBuffer, expectedSignatureBuffer);
  }

  verifyPresignedAccess(key: string, query: Record<string, any> | URLSearchParams): { ok: true } | { ok: false; message: string } {
    if (this.options.mode === "public") {
      return { ok: true };
    }

    const getQueryValue = (name: string) => {
      const value = query instanceof URLSearchParams ? query.get(name) : query[name];
      return Array.isArray(value) ? value[0] : value;
    };

    const expiresValue = getQueryValue("expires");
    const signature = getQueryValue("signature");
    if (typeof expiresValue !== "string" || !/^\d+$/.test(expiresValue) || typeof signature !== "string") {
      return { ok: false, message: "Missing signature" };
    }

    const expires = parseInt(expiresValue, 10);
    if (Date.now() / 1000 > expires) {
      return { ok: false, message: "Signature expired" };
    }

    const urlPath = `${this.expressBase}/${key}`;
    const expectedSignature = this.sign(urlPath, expires);
    const legacyExpectedSignature = this.sign(key, expires);
    if (
      !this.signaturesMatch(signature, expectedSignature)
      && !this.signaturesMatch(signature, legacyExpectedSignature)
    ) {
      return { ok: false, message: "Invalid signature" };
    }

    return { ok: true };
  }

  parseKeyWithQuery(keyOrUrl: string): { key: string; query: URLSearchParams } {
    const queryStart = keyOrUrl.indexOf("?");
    const rawPath = queryStart === -1 ? keyOrUrl : keyOrUrl.slice(0, queryStart);
    const query = new URLSearchParams(queryStart === -1 ? "" : keyOrUrl.slice(queryStart + 1));
    let key = rawPath;

    try {
      const normalizedUrl = keyOrUrl.startsWith("//") ? `https:${keyOrUrl}` : keyOrUrl;
      const parsedUrl = new URL(normalizedUrl, "http://localhost");
      if (keyOrUrl.startsWith("/") || /^[a-zA-Z][a-zA-Z\d+\-.]*:/.test(keyOrUrl) || keyOrUrl.startsWith("//")) {
        key = decodeURIComponent(parsedUrl.pathname);
      }
    } catch {
      // Keep raw path when input is a plain storage key.
    }

    if (key.startsWith(this.expressBase)) {
      key = key.slice(this.expressBase.length);
    }

    return {
      key: key.replace(/^\/+/, ""),
      query,
    };
  }


  /**
   * This method should return the presigned URL for the given key capable of upload (adapter user will call PUT multipart form data to this URL within expiresIn seconds after link generation).
   * By default file which will be uploaded on PUT should be marked for deletion. So if during 24h it is not marked for not deletion, it adapter should delete it forever.
   * The PUT method should fail if the file already exists.
   * 
   * Adapter user will always pass next parameters to the method:
   * @param key - The key of the file to be uploaded e.g. "uploads/file.txt"
   * @param expiresIn - The expiration time in seconds for the presigned URL
   * @param contentType - The content type of the file to be uploaded, e.g. "image/png"
   * 
   * @returns A promise that resolves to an object containing the upload URL and any extra parameters which should be sent with PUT multipart form data
   */
  async getUploadSignedUrl(
    key: string,
    contentType: string,
    expiresIn = 3600,
    contentLength?: number
  ): Promise<{ uploadUrl: string; uploadExtraParams: Record<string, string> }> {
    const urlPath = `${this.expressBase}/${key}`;
    const payload = contentLength == null ? { contentType } : { contentType, contentLength: String(contentLength) };

    return {
      uploadUrl: this.presignUrl(urlPath, expiresIn, payload),
      uploadExtraParams: {}
    }
  }

  
  /**
   * This method should return the URL for the given key capable of download (200 GET request with response body or 200 HEAD request without response body).
   * If adapter configured to store objects publically, this method should return the public URL of the file.
   * If adapter configured to no allow public storing of images, this method should return the presigned URL for the file.
   * 
   * @param key - The key of the file to be downloaded e.g. "uploads/file.txt"
   * @param expiresIn - The expiration time in seconds for the presigned URL
   */
  async getDownloadUrl(key: string, _expiresIn = 3600): Promise<string> {
    const urlPath = `${this.expressBase}/${key}`;
    if (this.options.mode === "public") {
      return this.encodeUrlPath(urlPath);
    } else {
      return this.presignUrl(urlPath, _expiresIn);
    }
  }

  async markKeyForDeletation(key: string): Promise<void> {
    afLogger.warn("Method \"markKeyForDeletation\" is deprecated. Please update upload plugin");
    this.markKeyForDeletion(key);
  }

  async markKeyForNotDeletation(key: string): Promise<void> {
    afLogger.warn("Method \"markKeyForNotDeletation\" is deprecated. Please update upload plugin");
    this.markKeyForNotDeletion(key);
  }

  async markKeyForDeletion(key: string): Promise<void> {
    const metadata = await this.metadataDb.get(key).catch((e) => {
      afLogger.error(`Could not read metadata from db: ${e}`);
      throw new Error(`Could not read metadata from db: ${e}`);
    });
    if (!metadata) {
      afLogger.error(`Metadata for key ${key} not found`);
      return;
    }
    // marking never worked before cleanupEnabled was added (level returns undefined for missing keys
    // instead of throwing), so files uploaded earlier are kept, as they always were
    if (!JSON.parse(metadata).cleanupEnabled) {
      return;
    }

    if (await this.candidatesForDeletionDb.get(key) !== undefined) {
      return;
    }
    try {
      // the grace period is counted from the moment of marking, not from the upload
      await this.candidatesForDeletionDb.put(key, String(Date.now()))
    } catch (e) {
      afLogger.error(`Could not write metadata to db: ${e}`);
      throw new Error(`Could not write metadata to db: ${e}`);
    }
  }

  /**
   * This method should mark the file for deletion.
   * If file is marked for delation and exists more then 24h (since creation date) it should be deleted.
   * This method should work even if the file does not exist yet (e.g. only presigned URL was generated).
   * @param key - The key of the file to be uploaded e.g. "uploads/file.txt"
   */
  async markKeyForNotDeletion(key: string): Promise<void> {
    try {
      // if key exists, delete it
      await this.candidatesForDeletionDb.del(key);
    } catch (e) {
      // if key does not exist, do nothing
    }
  }

  async setupLifecycle(userUniqueIntanceId): Promise<void> {

    if (!this.options.fileSystemFolder) {
      throw new Error("fileSystemFolder is not set in the options");
    }
    if (!this.options.signingSecret) {
      throw new Error("signingSecret is not set in the options");
    }

    // check if folder exists and try to create it if not
    // if it is not possible to create the folder, throw an error
    try {
      await fs.mkdir(this.options.fileSystemFolder, { recursive: true });
    } catch (e) {
      throw new Error(`Could not create folder ${this.options.fileSystemFolder}: ${e}`);
    }
    // check if folder is writable
    try {
      await fs.access(this.options.fileSystemFolder, fs.constants.W_OK);
    } catch (e) {
      throw new Error(`fileSystemFolder folder ${this.options.fileSystemFolder} is not writable: ${e}`);
    }
    // check if folder is readable
    try {
      await fs.access(this.options.fileSystemFolder, fs.constants.R_OK);
    } catch (e) {
      throw new Error(`fileSystemFolder folder ${this.options.fileSystemFolder} is not readable: ${e}`);
    }

    this.stores = {
      metadata: new Level(path.join(this.options.fileSystemFolder, userUniqueIntanceId, 'metadata')),
      candidatesForDeletion: new Level(path.join(this.options.fileSystemFolder, userUniqueIntanceId, 'candidatesForDeletion')),
    };
    this.stores.metadata.open().catch((e) => {
      afLogger.error(`Files in ${this.options.fileSystemFolder} can not be uploaded or opened until their metadata store opens. Only one process can use this folder at a time: ${e.cause ?? e}`);
    });

    //@ts-ignore
    const expressInstance: Express = global.adminforth.express.expressApp;
    const prefix = global.adminforth.config.baseUrl || '/';

    const slashedPrefix = prefix.endsWith('/') ? prefix : `${prefix}/`;
    this.adminforthSlashedPrefix = slashedPrefix;
    if (!this.options.adminServeBaseUrl) {
      this.expressBase = `${slashedPrefix}uploaded-static/${userUniqueIntanceId}`
    } else {
      if (AdminForthStorageAdapterLocalFilesystem.registredPrexises.includes(this.options.adminServeBaseUrl) || AdminForthStorageAdapterLocalFilesystem.registredPrexises.includes(`/${this.options.adminServeBaseUrl}`)) {
        throw new Error(`adminServeBaseUrl ${this.options.adminServeBaseUrl} already registered, by another instance of local filesystem adapter. 
          Each adapter instahce should have unique adminServeBaseUrl by design.
        `);
      }

      AdminForthStorageAdapterLocalFilesystem.registredPrexises.push(this.options.adminServeBaseUrl);
      this.expressBase = `${slashedPrefix}${this.options.adminServeBaseUrl}`;

    }
    
    // e.g. the generate-models command
    if (!expressInstance) return afLogger.warn(`Files of ${this.options.fileSystemFolder} are not served: admin.express.serve() was not called before admin.discoverDatabases() finished`);

    const isExpress4 = "lazyrouter" in expressInstance;
    const addRoute = (method: "put" | "get" | "head", handler: (req: any, res: any) => Promise<any>) => {
      expressInstance[method](`${this.expressBase}/${isExpress4 ? "*" : "*splat"}`, (req: any, res: any, next: any) => {
        if (isExpress4) {
          req.params.splat = req.params[0];
        }
        handler(req, res).catch(next); // express 4 does not catch errors of async handlers
      });
    };

    // add express PUT endpoint for uploading files
    addRoute("put", async (req: any, res: any) => {
      const fullUrl = `${req.protocol}://${req.get('host')}${req.originalUrl}`;
      const ulr = new URL(fullUrl);
      const key = decodeURIComponent(ulr.pathname).replace(this.expressBase, '').replace(/^\/+/, ''); // remove base and leading slashes

      // get content type from headers
      const contentType = req.headers["content-type"] as string;
      if (!contentType) {
        return res.status(400).send("Content type is required");
      }

      const filePath = path.resolve(this.options.fileSystemFolder, key);

      // Ensure filePath is within fileSystemFolder
      const basePath = path.resolve(this.options.fileSystemFolder);
      if (!filePath.startsWith(basePath + path.sep)) {
        return res.status(400).send("Invalid key, access denied");
      }

      //verify presigned URL
      const expires = parseInt(req.query.expires as string);
      const signature = req.query.signature as string;
      const signedContentLength = req.query.contentLength as string | undefined;
      const payload = signedContentLength === undefined ? { contentType } : { contentType, contentLength: signedContentLength };

      const expectedSignature = this.sign(
        `${this.expressBase}/${key}`, expires, payload);
      if (signature !== expectedSignature) {
        return res.status(403).send("Invalid signature");
      }
      if (Date.now() / 1000 > expires) {
        return res.status(403).send("Signature expired");
      }
      // check if content type is valid
      if (contentType !== req.headers["content-type"]) {
        return res.status(400).send("Invalid content type");
      }
      // node reads exactly Content-Length bytes of the body, so checking the header is enough
      if (signedContentLength !== undefined && req.headers["content-length"] !== signedContentLength) {
        return res.status(400).send("Invalid content length");
      }

      // check if file already exists
      try {
        await fs.access(filePath);
        return res.status(409).send("File already exists");
      } catch (e) {
        // file does not exist, continue
      }
      // create folder if it does not exist
      const folderPath = path.dirname(filePath);
      try {
        await fs.mkdir(folderPath, { recursive: true });
      } catch (e) {
        return res.status(500).send(`Could not create folder ${folderPath}: ${e}`);
      }
      // the client can be gone by now, then the close event below never comes
      if (req.destroyed && !req.readableEnded) return;
      // write file to disk
      const writeStream = createWriteStream(filePath, { flags: "wx" });
      req.pipe(writeStream).on("error", async (e: any) => {
        // read the rest of the body, or the client gets the answer only after a timeout
        req.resume();
        // Node joins both errors when the client leaves while the file is opened
        if (e.code === "EEXIST" || e.errors?.some((x: any) => x.code === "EEXIST")) {
          return res.status(409).send("File already exists");
        }
        // a partial file would answer 409 to a retry and has no metadata, so the cleanup never finds it
        await fs.rm(filePath, { force: true }).catch(() => {});
        res.status(500).send(`Could not write file: ${e.code}`);
      });
      req.on("close", () => {
        if (!req.readableEnded) {
          writeStream.destroy(new Error("Upload was interrupted"));
        }
      });
      writeStream.on("finish", async () => {
        // write metadata to db, it has to be there before marking the file for deletion
        try {
          await this.metadataDb.put(key,
            JSON.stringify({
              contentType: contentType,
              createdAt: +Date.now(),
              size: writeStream.bytesWritten,
              cleanupEnabled: true,
            })
          );
        } catch (e) {
          afLogger.error(`Could not write metadata to db: ${e}`);
          // without metadata the file can not be opened, and it would answer 409 to the next try
          await fs.rm(filePath, { force: true }).catch(() => {});
          return res.status(500).send("Could not write metadata");
        }

        try {
          await this.markKeyForDeletion(key);
        } catch (e) {
          // the file is stored anyway, without the mark it is just not cleaned up if the record is not saved
          afLogger.error(`Could not mark ${key} for deletion: ${e}`);
        }

        res.status(200).send("File uploaded");
      });
    });

    // add express GET endpoint for downloading files
    addRoute("get", async (req: any, res: any) => {
      const key = [].concat(req.params.splat ?? []).join('/'); // express5 named wildcard: req.params.splat is an array of path segments
      const filePath = path.resolve(this.options.fileSystemFolder, key);

      const presignedAccess = this.verifyPresignedAccess(key, req.query);
      if (presignedAccess.ok === false) {
        return res.status(403).send(presignedAccess.message);
      }

      // Ensure filePath is within fileSystemFolder
      const basePath = path.resolve(this.options.fileSystemFolder);
      if (!filePath.startsWith(basePath + path.sep)) {
        return res.status(400).send("Invalid key, access denied");
      }

      // check if file exists
      try {
        await fs.access(filePath);
      } catch (e) {
        return res.status(404).send("File not found");
      }

      // add metadata to response headers
      const metadata = await this.metadataDb.get(key).catch((e) => {
        throw new Error(`Could not read metadata for ${key} from db: ${e}`);
      });
      if (!metadata) {
        return res.status(404).send("Metadata not found");
      }
      const metadataParsed = JSON.parse(metadata);
      // send file to client
      res.sendFile(
        filePath, 
        {
          dotfiles: "allow",
          headers: {
            "Content-Type": metadataParsed.contentType,
            "X-Content-Type-Options": "nosniff",
            "Content-Length": metadataParsed.size,
            "Last-Modified": new Date(metadataParsed.createdAt).toUTCString(),
            "ETag": crypto.createHash("md5").update(metadata).digest("hex"),
          },
        },
        (err) => {
          if (err) {
            afLogger.error(`Could not send file ${filePath}: ${err}`);

            if (!res.headersSent) {
              res.status(500).send("Could not send file");
            }
          }
        }
      );
    });

    this.putLastListenerToTheBeginningOfTheStack(expressInstance);



    // add HEAD endpoint for returning file metadata
    addRoute("head", async (req: any, res: any) => {
      const key = [].concat(req.params.splat ?? []).join('/'); // express5 named wildcard: req.params.splat is an array of path segments
      const filePath = path.resolve(this.options.fileSystemFolder, key);

      const presignedAccess = this.verifyPresignedAccess(key, req.query);
      if (presignedAccess.ok === false) {
        return res.status(403).send(presignedAccess.message);
      }

      // Ensure filePath is within fileSystemFolder
      const basePath = path.resolve(this.options.fileSystemFolder);
      if (!filePath.startsWith(basePath + path.sep)) {
        return res.status(400).send("Invalid key, access denied");
      }

      // check if file exists
      try {
        await fs.access(filePath);
      } catch (e) {
        return res.status(404).send("File not found");
      }

      // add metadata to response headers
      const metadata = await this.metadataDb.get(key).catch((e) => {
        throw new Error(`Could not read metadata for ${key} from db: ${e}`);
      });
      if (!metadata) {
        return res.status(404).send("Metadata not found");
      }
      const metadataParsed = JSON.parse(metadata);
      res.setHeader("Content-Type", metadataParsed.contentType);
      res.setHeader("X-Content-Type-Options", "nosniff");
      res.setHeader("Content-Length", metadataParsed.size);
      res.setHeader("Last-Modified", new Date(metadataParsed.createdAt).toUTCString());
      res.setHeader("ETag", crypto.createHash("md5").update(metadata).digest("hex"));
      res.status(200).end();
    });
    this.putLastListenerToTheBeginningOfTheStack(expressInstance);


    // run scheduler every 10 minutes to delete files marked for deletion;
    // an error thrown from setInterval would crash the process, so it is only logged
    setInterval(() => {
      this.deleteExpiredCandidates().catch((e) => {
        afLogger.error(`Could not clean up marked files: ${e}`);
      });
    }, 10 * 60 * 1000);

  }

  async deleteExpiredCandidates(): Promise<void> {
    const now = +Date.now();
    const keys = await this.candidatesForDeletionDb.keys().all();
    for (const key of keys) {
      const markedAt = await this.candidatesForDeletionDb.get(key);
      if (markedAt === undefined || now - +markedAt <= 24 * 60 * 60 * 1000) {
        continue;
      }
      // every key is handled on its own, so one broken file doesn't stop the others
      try {
        await fs.unlink(path.resolve(this.options.fileSystemFolder, key));
      } catch (e) {
        // the file could be removed by hand, then only its records are left to drop
        if (e.code !== "ENOENT") {
          afLogger.error(`Could not delete file ${key}: ${e}`);
          continue;
        }
      }
      try {
        await this.metadataDb.del(key);
        await this.candidatesForDeletionDb.del(key);
      } catch (e) {
        afLogger.error(`Could not delete records of ${key} from db: ${e}`);
      }
    }
  }

  async objectCanBeAccesedPublicly(): Promise<boolean> {
    return this.options.mode === "public";
  }

  putLastListenerToTheBeginningOfTheStack(expressInstance) {
    // since adminforth might already registred /* endpoint we need to reorder the routes
    // Express 5 removed app._router; the router is exposed as app.router (Express 4 keeps _router).
    const stack = (expressInstance._router ?? expressInstance.router).stack;
    const adpaterListnerLayer = stack.pop(); // route is last, just pop it
    // find the assets route of adminforth: assets/*splat on express 5, assets/* on express 4
    const wildcardIndex = stack.findIndex((layer) => {
      return layer.route && [`${this.adminforthSlashedPrefix}assets/*splat`, `${this.adminforthSlashedPrefix}assets/*`].includes(layer.route.path);
    });
    if (wildcardIndex === -1) {
      // if not found, just push it to the end, e.g. if discover databse and this method executed before 
      // adminforth registered the wildcard route
      stack.push(adpaterListnerLayer);
    } else {
      stack.splice(wildcardIndex, 0, adpaterListnerLayer); // insert before wildcard
    }
  }

  /**
   * Checks if the URL belongs to this local filesystem storage instance.
   * It checks if the URL starts with the base path registered in Express.
   * * @param url - The URL to check
   */
  async isInternalUrl(url: string): Promise<boolean> {

    if (url.startsWith('/') && !url.startsWith('//')) {
      return true;
    }

    if (url.startsWith(this.expressBase)) {
      return true;
    }

    try {
      const normalizedUrl = url.startsWith('//') ? `https:${url}` : url;
      const parsedUrl = new URL(normalizedUrl, 'http://localhost'); 
      
      return parsedUrl.pathname.startsWith(this.expressBase);
    } catch {
      return false;
    }
  }

  /**
   * This method should return the key as a data URL (base64 encoded string).
   * A plain storage key is a trusted server-side read, like in the S3 adapters;
   * a download URL must carry a valid signature.
   * @param key - The key of the file to be converted to a data URL
   * @returns A promise that resolves to a string containing the data URL
   */
   async getKeyAsDataURL(key: string): Promise<string> {
    const parsed = this.parseKeyWithQuery(key);
    // the name of a stored file can contain "?" too
    const isPlainKey = parsed.key === key || await this.metadataDb.get(key) !== undefined;

    if (!isPlainKey) {
      key = parsed.key;
      const presignedAccess = this.verifyPresignedAccess(key, parsed.query);
      if (presignedAccess.ok === false) {
        throw new Error(presignedAccess.message);
      }
    }

    const filePath = path.resolve(this.options.fileSystemFolder, key);

    // Ensure filePath is within fileSystemFolder
    const basePath = path.resolve(this.options.fileSystemFolder);
    if (!filePath.startsWith(basePath + path.sep)) {
      throw new Error("Invalid key, access denied");
    }

    // check if file exists
    try {
      await fs.access(filePath);
    } catch (e) {
      throw new Error("File not found");
    }

    // read file and convert to base64
    const fileBuffer = await fs.readFile(filePath);
    const base64 = fileBuffer.toString("base64");
    const metadata = await this.metadataDb.get(key).catch((e) => {
      afLogger.error(`Could not read metadata from db: ${e}`);
      throw new Error(`Could not read metadata from db: ${e}`);
    });
    if (!metadata) {
      throw new Error(`Metadata for key ${key} not found`);
    }
    const metadataParsed = JSON.parse(metadata);
    const dataUrl = `data:${metadataParsed.contentType};base64,${base64}`;
    return dataUrl;
  }

  /**
   * Creates an object writer for the specified key and content type.
   * For example, this can be used to write large files in chunks or streams (AWS S3 Multipart Upload).
   * @param key - The key of the file to be written e.g. "uploads/file.txt"
   * @param contentType - The MIME type of the file to be written e.g. "image/png"
   */
  async createWriteStream(key: string, contentType: string): Promise<any> {
    throw new Error("method is not implemented yet");
  }

}
