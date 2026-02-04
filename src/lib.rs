use serde::{Deserialize, Serialize};
use worker::*;

#[derive(Deserialize, Serialize)]
struct LocalUploadedPart {
    #[serde(rename = "partNumber")]
    part_number: u16,
    etag: String,
}

#[derive(Deserialize, Serialize)]
struct MpuCompleteBody {
    parts: Vec<LocalUploadedPart>,
}

#[event(fetch)]
pub async fn main(req: Request, env: Env, _ctx: Context) -> Result<Response> {
    let router = Router::new();

    router
        .get("/", |_, _| {
            Response::from_json(&serde_json::json!({
                "message": "Rust R2 Uploader v1.0.0",
                "healthy": true,
                "timestamp": Date::now().to_string()
            }))
        })
        .get_async("/:key", |_, ctx| async move {
            let key = ctx.param("key").unwrap();
            let bucket = ctx.env.bucket("R2_BUCKET")?;
            match bucket.get(key).execute().await? {
                Some(object) => {
                    let headers = Headers::new();
                    headers.set(
                        "Content-Type",
                        &object.http_metadata().content_type.unwrap_or_default(),
                    )?;
                    let body = object.body().ok_or("No body")?.response_body()?;
                    Ok(Response::from_body(body)?.with_headers(headers))
                }
                None => Response::error("Not Found", 404),
            }
        })
        .put_async("/:key", |mut req, ctx| async move {
            let key = ctx.param("key").unwrap();
            let bucket = ctx.env.bucket("R2_BUCKET")?;
            let body = req.bytes().await?;
            bucket.put(key, body).execute().await?;
            Response::ok("Upload successful")
        })
        .delete_async("/:key", |_, ctx| async move {
            let key = ctx.param("key").unwrap();
            let bucket = ctx.env.bucket("R2_BUCKET")?;
            bucket.delete(key).await?;
            Response::empty()
        })
        .post_async("/mpu/create/:key", |_, ctx| async move {
            let key = ctx.param("key").unwrap();
            let bucket = ctx.env.bucket("R2_BUCKET")?;
            let mpu: MultipartUpload = bucket.create_multipart_upload(key).execute().await?;
            Response::from_json(&serde_json::json!({ "uploadId": mpu.upload_id().await }))
        })
        .put_async("/mpu/:key", |mut req, ctx| async move {
            let key = ctx.param("key").unwrap();
            let url = req.url()?;
            let query: std::collections::HashMap<_, _> = url.query_pairs().collect();
            let upload_id = query.get("uploadId").ok_or("Missing uploadId")?;
            let part_number = query
                .get("partNumber")
                .ok_or("Missing partNumber")?
                .parse::<u16>()
                .map_err(|_| "Invalid partNumber")?;

            let bucket = ctx.env.bucket("R2_BUCKET")?;
            let mpu = bucket.resume_multipart_upload(key, upload_id.to_string())?;
            let part: UploadedPart = mpu.upload_part(part_number, req.bytes().await?).await?;
            Response::from_json(&serde_json::json!({ "etag": part.etag() }))
        })
        .post_async("/mpu/complete/:key", |mut req, ctx| async move {
            let key = ctx.param("key").unwrap();
            let url = req.url()?;
            let upload_id = url
                .query_pairs()
                .find(|(k, _)| k == "uploadId")
                .map(|(_, v)| v)
                .ok_or("Missing uploadId")?;

            let body: MpuCompleteBody = req.json().await?;
            let bucket = ctx.env.bucket("R2_BUCKET")?;
            let mpu = bucket.resume_multipart_upload(key, upload_id.to_string())?;

            let parts: Vec<worker::UploadedPart> = body
                .parts
                .iter()
                .map(|p| worker::UploadedPart::new(p.part_number, p.etag.clone()))
                .collect();

            mpu.complete(parts).await?;
            Response::ok("Complete")
        })
        .run(req, env)
        .await
}
