use core::str;
use std::io::SeekFrom;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, bail, ensure};
use async_tempfile::TempFile;
use futures::TryStreamExt;
use reqwest::{Method, StatusCode, header};
use tokio::fs::{self};
use tokio::io::{AsyncSeekExt, AsyncWriteExt, BufWriter};
use tokio::process::Command;
use tokio::task::JoinSet;
use tokio_util::io::StreamReader;

use crate::bilibili::{Client, ErrorForStatusExt};
use crate::config::{ARGS, ConcurrentDownloadLimit};

pub struct Downloader {
    client: Client,
}

impl Downloader {
    // Downloader 使用带有默认 Header 的 Client 构建
    // 拿到 url 后下载文件不需要任何 cookie 作为身份凭证
    // 但如果不设置默认 Header，下载时会遇到 403 Forbidden 错误
    pub fn new(client: Client) -> Self {
        Self { client }
    }

    pub async fn fetch(&self, url: &str, path: &Path, concurrent_download: &ConcurrentDownloadLimit) -> Result<()> {
        let mut temp_file = TempFile::new().await?;
        self.fetch_internal(url, &mut temp_file, false, concurrent_download)
            .await?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).await?;
        }
        fs::copy(temp_file.file_path(), path).await?;
        // temp_file 的 drop 需要 std::fs::remove_file
        // 如果交由 rust 自动执行虽然逻辑正确但会略微阻塞异步上下文
        // 尽量主动调用，保证正常执行的情况下文件清除操作由 spawn_blocking 在专门线程中完成
        temp_file.drop_async().await;
        Ok(())
    }

    pub async fn multi_fetch(
        &self,
        urls: &[&str],
        path: &Path,
        concurrent_download: &ConcurrentDownloadLimit,
    ) -> Result<()> {
        let temp_file = self.multi_fetch_internal(urls, true, concurrent_download).await?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).await?;
        }
        fs::copy(temp_file.file_path(), path).await?;
        temp_file.drop_async().await;
        Ok(())
    }

    pub async fn multi_fetch_and_merge(
        &self,
        video_urls: &[&str],
        audio_urls: &[&str],
        path: &Path,
        concurrent_download: &ConcurrentDownloadLimit,
    ) -> Result<()> {
        let (video_temp_file, audio_temp_file) = tokio::try_join!(
            self.multi_fetch_internal(video_urls, true, concurrent_download),
            self.multi_fetch_internal(audio_urls, true, concurrent_download)
        )?;
        let final_temp_file = TempFile::new().await?;
        let output = Command::new(ARGS.ffmpeg_path.as_deref().unwrap_or("ffmpeg"))
            .args([
                "-i",
                video_temp_file.file_path().to_string_lossy().as_ref(),
                "-i",
                audio_temp_file.file_path().to_string_lossy().as_ref(),
                "-c",
                "copy",
                "-strict",
                "unofficial",
                "-f",
                "mp4",
                "-y",
                final_temp_file.file_path().to_string_lossy().as_ref(),
            ])
            .output()
            .await
            .context("failed to run ffmpeg")?;
        if !output.status.success() {
            bail!("ffmpeg error: {}", str::from_utf8(&output.stderr).unwrap_or("unknown"));
        }
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).await?;
        }
        fs::copy(final_temp_file.file_path(), path).await?;
        tokio::join!(
            video_temp_file.drop_async(),
            audio_temp_file.drop_async(),
            final_temp_file.drop_async()
        );
        Ok(())
    }

    async fn multi_fetch_internal(
        &self,
        urls: &[&str],
        is_stream: bool,
        concurrent_download: &ConcurrentDownloadLimit,
    ) -> Result<TempFile> {
        if urls.is_empty() {
            bail!("no urls provided");
        }
        let mut temp_file = TempFile::new().await?;
        // 候选地址：原始地址 -> 等待后重试原始地址 -> 替换为备用 upos 节点的地址
        let mut candidates: Vec<(String, bool)> = urls.iter().map(|u| (u.to_string(), false)).collect();
        candidates.extend(urls.iter().enumerate().map(|(i, u)| (u.to_string(), i == 0)));
        if is_stream {
            let hosts = std::env::var("BILI_SYNC_UPOS_HOSTS")
                .unwrap_or_else(|_| "upos-sz-mirrorcos.bilivideo.com,upos-sz-mirrorali.bilivideo.com".to_owned());
            if let Some(mut parsed) = urls
                .iter()
                .filter_map(|u| reqwest::Url::parse(u).ok())
                .find(|u| u.host_str().is_some_and(|h| h.starts_with("upos-")))
            {
                // akamai 节点的地址带有专属 token，换节点时优先选用非 akamai 的地址
                if let Some(better) = urls.iter().filter_map(|u| reqwest::Url::parse(u).ok()).find(|u| {
                    u.host_str()
                        .is_some_and(|h| h.starts_with("upos-") && h.ends_with("bilivideo.com"))
                }) {
                    parsed = better;
                }
                for host in hosts.split(',').map(str::trim).filter(|h| !h.is_empty()) {
                    if parsed.host_str() == Some(host) {
                        continue;
                    }
                    let mut replaced = parsed.clone();
                    if replaced.set_host(Some(host)).is_ok() {
                        candidates.push((replaced.to_string(), false));
                    }
                }
            }
        }
        let mut errors = Vec::new();
        for (url, wait) in &candidates {
            if *wait {
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            }
            match self
                .fetch_internal(url, &mut temp_file, is_stream, concurrent_download)
                .await
            {
                Ok(_) => return Ok(temp_file),
                Err(e) => {
                    let host = reqwest::Url::parse(url)
                        .ok()
                        .and_then(|u| u.host_str().map(ToOwned::to_owned))
                        .unwrap_or_default();
                    warn!("从 {} 下载失败，尝试下一个地址：{:#}", host, e);
                    errors.push(format!("[{}] {:#}", host, e));
                    temp_file.set_len(0).await?;
                    temp_file.rewind().await?;
                }
            }
        }
        temp_file.drop_async().await;
        // 此处故意返回普通错误：CDN 节点的 403 多为节点自身问题，不应视作风控而终止整轮任务
        bail!(
            "failed to download file from all {} candidates: {}",
            candidates.len(),
            errors.join(" | ")
        );
    }

    async fn fetch_internal(
        &self,
        url: &str,
        file: &mut TempFile,
        is_stream: bool,
        concurrent_download: &ConcurrentDownloadLimit,
    ) -> Result<()> {
        if concurrent_download.enable {
            self.fetch_parallel(url, file, is_stream, concurrent_download).await
        } else if is_stream {
            self.fetch_stream_serial(url, file).await
        } else {
            self.fetch_serial(url, file).await
        }
    }

    /// 海外 CDN 节点（akamai、cosov）会拒绝不带 Range 或 Range 不闭合的音视频流请求（403 / 567），
    /// 因此流的单线程下载也需要先探测文件大小，再使用闭合的 Range 请求完整内容
    async fn fetch_stream_serial(&self, url: &str, file: &mut TempFile) -> Result<()> {
        let resp = self
            .client
            .request(Method::GET, url, None)
            .header(header::RANGE, "bytes=0-0")
            .send()
            .await?
            .error_for_status_ext()
            .await?;
        if resp.status() != StatusCode::PARTIAL_CONTENT {
            return self.fetch_serial(url, file).await;
        }
        match resp.header_file_size() {
            Some(file_size) if file_size > 0 => self.fetch_ranged(url, file, file_size).await,
            _ => self.fetch_serial(url, file).await,
        }
    }

    async fn fetch_ranged(&self, url: &str, file: &mut TempFile, file_size: u64) -> Result<()> {
        let resp = self
            .client
            .request(Method::GET, url, None)
            .header(header::RANGE, format!("bytes=0-{}", file_size - 1))
            .send()
            .await?
            .error_for_status_ext()
            .await?;
        let mut stream_reader = StreamReader::new(resp.bytes_stream().map_err(std::io::Error::other));
        let mut file_writer = BufWriter::with_capacity(2 * 1024 * 1024, file);
        let received = tokio::io::copy(&mut stream_reader, &mut file_writer).await?;
        file_writer.flush().await?;
        ensure!(
            received == file_size,
            "downloaded bytes mismatch: expected {}, got {}",
            file_size,
            received
        );
        Ok(())
    }

    async fn fetch_serial(&self, url: &str, file: &mut TempFile) -> Result<()> {
        let resp = self
            .client
            .request(Method::GET, url, None)
            .send()
            .await?
            .error_for_status_ext()
            .await?;
        let expected = resp.header_content_length();
        let mut stream_reader = StreamReader::new(resp.bytes_stream().map_err(std::io::Error::other));
        let mut file_writer = BufWriter::with_capacity(2 * 1024 * 1024, file);
        let received = tokio::io::copy(&mut stream_reader, &mut file_writer).await?;
        file_writer.flush().await?;
        if let Some(expected) = expected {
            ensure!(
                received == expected,
                "downloaded bytes mismatch: expected {}, got {}",
                expected,
                received
            );
        }
        Ok(())
    }

    async fn fetch_parallel(
        &self,
        url: &str,
        file: &mut TempFile,
        is_stream: bool,
        concurrent_download: &ConcurrentDownloadLimit,
    ) -> Result<()> {
        let (concurrency, threshold) = (concurrent_download.concurrency, concurrent_download.threshold);
        let file_size = if is_stream {
            // B 站视频、音频流存在 HEAD 为 404 但 GET 正常的情况，此处假设支持分块，直接使用携带 Range 头的 GET 请求探测
            let resp = self
                .client
                .request(Method::GET, url, None)
                .header(header::RANGE, "bytes=0-0")
                .send()
                .await?
                .error_for_status_ext()
                .await?;
            if resp.status() != StatusCode::PARTIAL_CONTENT {
                return self.fetch_serial(url, file).await;
            }
            resp.header_file_size()
        } else {
            // 对于普通文件，直接使用常规的 HEAD 请求探测
            let resp = self
                .client
                .request(Method::HEAD, url, None)
                .send()
                .await?
                .error_for_status_ext()
                .await?;
            if resp
                .headers()
                .get(header::ACCEPT_RANGES)
                // https://developer.mozilla.org/en-US/docs/Web/HTTP/Reference/Headers/Accept-Ranges#none
                .is_none_or(|v| v.to_str().unwrap_or_default() == "none")
            {
                return self.fetch_serial(url, file).await;
            }
            resp.header_content_length()
        };
        let Some(file_size) = file_size else {
            return self.fetch_serial(url, file).await;
        };
        let chunk_size = file_size / concurrency as u64;
        if chunk_size < threshold {
            if is_stream && file_size > 0 {
                return self.fetch_ranged(url, file, file_size).await;
            }
            return self.fetch_serial(url, file).await;
        }
        file.set_len(file_size).await?;
        let mut tasks = JoinSet::new();
        let url = Arc::new(url.to_string());
        for i in 0..concurrency {
            let start = i as u64 * chunk_size;
            let end = if i == concurrency - 1 {
                file_size
            } else {
                start + chunk_size
            } - 1;
            let (url_clone, client_clone) = (url.clone(), self.client.clone());
            let mut file_clone = file.open_rw().await?;
            tasks.spawn(async move {
                file_clone.seek(SeekFrom::Start(start)).await?;
                let range_header = format!("bytes={}-{}", start, end);
                let resp = client_clone
                    .request(Method::GET, &url_clone, None)
                    .header(header::RANGE, &range_header)
                    .send()
                    .await?
                    .error_for_status_ext()
                    .await?;
                if let Some(content_length) = resp.header_content_length() {
                    ensure!(
                        content_length == end - start + 1,
                        "content length mismatch: expected {}, got {}",
                        end - start + 1,
                        content_length
                    );
                }
                let mut stream_reader = StreamReader::new(resp.bytes_stream().map_err(std::io::Error::other));
                let mut file_writer = BufWriter::with_capacity(2 * 1024 * 1024, file_clone);
                let received = tokio::io::copy(&mut stream_reader, &mut file_writer).await?;
                file_writer.flush().await?;
                ensure!(
                    received == end - start + 1,
                    "downloaded bytes mismatch: expected {}, got {}",
                    end - start + 1,
                    received,
                );
                Ok(())
            });
        }
        while let Some(res) = tasks.join_next().await {
            res??;
        }
        Ok(())
    }
}

/// reqwest.content_length() 居然指的是 body_size 而非 content-length header，没办法自己实现一下
/// https://github.com/seanmonstar/reqwest/issues/1814
trait ResponseExt {
    /// 获取 Content-Length 头的值
    fn header_content_length(&self) -> Option<u64>;
    /// 获取 Content-Range 头中的文件总大小部分
    fn header_file_size(&self) -> Option<u64>;
}

impl ResponseExt for reqwest::Response {
    fn header_content_length(&self) -> Option<u64> {
        self.headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok())
    }

    fn header_file_size(&self) -> Option<u64> {
        self.headers()
            .get(header::CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| {
                // Content-Range: bytes 0-0/800946
                s.rsplit_once('/')
            })
            .and_then(|(_, size_str)| size_str.parse::<u64>().ok())
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use anyhow::Result;

    use crate::bilibili::{BestStream, BiliClient, Video};
    use crate::config::VersionedConfig;
    use crate::database::setup_database;
    use crate::downloader::Downloader;

    #[ignore = "only for manual test"]
    #[tokio::test(flavor = "multi_thread")]
    async fn test_parse_and_download_video() -> Result<()> {
        VersionedConfig::init_for_test(&setup_database(Path::new("./test.sqlite")).await?).await?;
        let config = VersionedConfig::get().read();
        let client = BiliClient::new();
        let video = Video::new(&client, "BV1QJmaYKEv4", &config.credential);
        let pages = video.get_pages().await.expect("failed to get pages");
        let first_page = pages.into_iter().next().expect("no page found");
        let mut page_analyzer = video
            .get_page_analyzer(&first_page)
            .await
            .expect("failed to get page analyzer");
        let json_info = serde_json::to_string_pretty(&page_analyzer.info)?;
        tokio::fs::write("./debug_playurl.json", json_info).await?;
        let best_stream = page_analyzer
            .best_stream(&config.filter_option)
            .expect("failed to get best stream");
        let BestStream::VideoAudio {
            video,
            audio: Some(audio),
        } = best_stream
        else {
            panic!("best stream is not video & audio");
        };
        dbg!(&video);
        dbg!(&audio);
        let downloader = Downloader::new(client.client);
        downloader
            .multi_fetch_and_merge(
                &video.urls(true),
                &audio.urls(true),
                Path::new("./output.mp4"),
                &config.concurrent_limit.download,
            )
            .await
            .expect("failed to download video");
        Ok(())
    }
}
