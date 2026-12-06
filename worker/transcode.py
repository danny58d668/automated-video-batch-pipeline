from __future__ import annotations

import argparse
import json
import math
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time


MAX_INPUT_BYTES = 100 * 1024 * 1024
MAX_DURATION_SECONDS = 120
MAX_INPUT_DIMENSION = 1920
SUPPORTED_EXTENSIONS = {".mp4", ".mov", ".webm"}
SUPPORTED_FORMATS = {"mov", "mp4", "m4a", "3gp", "3g2", "mj2", "matroska", "webm"}

# Normalize non-square pixels first. FFmpeg autorotation happens before these
# filters; the second scale therefore also handles portrait videos.
VIDEO_FILTER = (
    "scale=w='max(2,trunc(iw*sar/2)*2)':h='max(2,trunc(ih/2)*2)',"
    "setsar=1,"
    "scale=w='min(iw,if(gte(iw,ih),1280,720))':"
    "h='min(ih,if(gte(iw,ih),720,1280))':"
    "force_original_aspect_ratio=decrease:force_divisible_by=2,setsar=1"
)


class TranscodeError(Exception):
    def __init__(self, code: str, message: str, details: str = "") -> None:
        super().__init__(message)
        self.code = code
        self.details = details


def find_binary(value: str) -> str:
    binary = shutil.which(value)
    if binary is None:
        raise TranscodeError("DEPENDENCY_MISSING", f"Executable not found: {value}")
    return binary


def run_process(command: list[str], timeout: int, code: str) -> str:
    """Use an argument list, no shell, and a disk-backed diagnostic log."""
    with tempfile.TemporaryFile() as log:
        try:
            result = subprocess.run(
                command,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=log,
                timeout=timeout,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise TranscodeError("PROCESS_TIMEOUT", f"Process exceeded {timeout} seconds.") from exc
        except OSError as exc:
            raise TranscodeError("PROCESS_START_FAILED", str(exc)) from exc
        if result.returncode != 0:
            log.seek(0, os.SEEK_END)
            log.seek(max(0, log.tell() - 4000))
            details = log.read().decode("utf-8", errors="replace").strip()
            raise TranscodeError(code, "Media process failed.", details)
        return result.stdout.decode("utf-8", errors="replace")


def probe_media(path: Path, ffprobe: str) -> dict:
    raw = run_process(
        [
            ffprobe, "-v", "error", "-protocol_whitelist", "file,pipe",
            "-format_whitelist", "mov,matroska,webm",
            "-show_entries",
            "format=format_name,duration:"
            "stream=index,codec_type,codec_name,width,height,duration:"
            "stream_disposition=attached_pic",
            "-of", "json", str(path),
        ],
        timeout=30,
        code="INVALID_MEDIA",
    )
    try:
        data = json.loads(raw)
        if not isinstance(data, dict):
            raise ValueError("Expected a media object")
        return data
    except (ValueError, TypeError) as exc:
        raise TranscodeError("INVALID_MEDIA", "Could not read media metadata.") from exc


def get_streams(metadata: dict) -> tuple[dict, dict | None]:
    streams = metadata.get("streams", [])
    video = next(
        (stream for stream in streams
         if stream.get("codec_type") == "video"
         and not stream.get("disposition", {}).get("attached_pic", 0)),
        None,
    )
    if video is None:
        raise TranscodeError("NO_VIDEO", "Input does not contain a video stream.")
    audio = next((stream for stream in streams if stream.get("codec_type") == "audio"), None)
    return video, audio


def duration_seconds(metadata: dict) -> float:
    values = [metadata.get("format", {}).get("duration")]
    values.extend(stream.get("duration") for stream in metadata.get("streams", []))
    durations = []
    for value in values:
        try:
            number = float(value)
        except (TypeError, ValueError):
            continue
        if math.isfinite(number) and number > 0:
            durations.append(number)
    if not durations:
        raise TranscodeError("UNKNOWN_DURATION", "A valid positive duration is required.")
    return max(durations)


def validate_input(source: Path, metadata: dict) -> tuple[dict, dict | None, float]:
    formats = set(metadata.get("format", {}).get("format_name", "").split(","))
    if not formats.intersection(SUPPORTED_FORMATS):
        raise TranscodeError("UNSUPPORTED_FORMAT", "Only MP4, MOV and WebM containers are supported.")
    video, audio = get_streams(metadata)
    width, height = int(video.get("width", 0)), int(video.get("height", 0))
    if min(width, height) < 2 or max(width, height) > MAX_INPUT_DIMENSION:
        raise TranscodeError("INVALID_DIMENSIONS", "Input dimensions must be between 2 and 1920 pixels.")
    duration = duration_seconds(metadata)
    if duration > MAX_DURATION_SECONDS:
        raise TranscodeError("VIDEO_TOO_LONG", "Input duration exceeds 120 seconds.")
    if not 0 < source.stat().st_size <= MAX_INPUT_BYTES:
        raise TranscodeError("INVALID_FILE_SIZE", "Input must be nonempty and at most 100 MiB.")
    return video, audio, duration


def transcode(args: argparse.Namespace) -> dict:
    started = time.monotonic()
    source = Path(args.input).expanduser().resolve()
    destination = Path(args.output).expanduser().absolute()
    if not source.is_file():
        raise TranscodeError("INPUT_NOT_FOUND", "Input must be an existing local file.")
    if source.suffix.lower() not in SUPPORTED_EXTENSIONS:
        raise TranscodeError("UNSUPPORTED_EXTENSION", "Input extension must be .mp4, .mov or .webm.")
    if destination.suffix.lower() != ".mp4":
        raise TranscodeError("INVALID_OUTPUT", "Output filename must end with .mp4.")
    if source == destination.resolve():
        raise TranscodeError("INVALID_OUTPUT", "Input and output must be different files.")
    if destination.exists() or destination.is_symlink():
        raise TranscodeError("OUTPUT_EXISTS", "Output already exists; choose a new filename.")
    input_bytes = source.stat().st_size
    if not 0 < input_bytes <= MAX_INPUT_BYTES:
        raise TranscodeError("INVALID_FILE_SIZE", "Input must be nonempty and at most 100 MiB.")

    ffmpeg = find_binary(args.ffmpeg_bin)
    ffprobe = find_binary(args.ffprobe_bin)
    metadata = probe_media(source, ffprobe)
    video, audio, input_duration = validate_input(source, metadata)
    destination.parent.mkdir(parents=True, exist_ok=True)

    reserved = False
    temporary: Path | None = None
    try:
        # Reserve without overwriting another file; FFmpeg only writes the temp file.
        try:
            with destination.open("xb"):
                pass
        except FileExistsError as exc:
            raise TranscodeError("OUTPUT_EXISTS", "Output already exists; choose a new filename.") from exc
        reserved = True
        with tempfile.NamedTemporaryFile(
            prefix=".transcode-", suffix=".mp4", dir=destination.parent, delete=False
        ) as handle:
            temporary = Path(handle.name)

        command = [
            ffmpeg, "-hide_banner", "-loglevel", "error", "-nostdin", "-xerror", "-y",
            "-protocol_whitelist", "file,pipe", "-format_whitelist", "mov,matroska,webm",
            "-threads", "1", "-i", str(source), "-map", f"0:{int(video['index'])}",
        ]
        if audio is not None:
            command.extend(["-map", f"0:{int(audio['index'])}", "-c:a", "aac", "-b:a", "128k"])
        else:
            command.append("-an")
        command.extend([
            "-sn", "-dn", "-map_metadata", "-1", "-map_chapters", "-1",
            "-vf", VIDEO_FILTER, "-filter_threads", "1",
            "-c:v", "libx264", "-preset", "veryfast", "-crf", "23",
            "-pix_fmt", "yuv420p", "-threads", "1",
            "-t", str(MAX_DURATION_SECONDS), "-movflags", "+faststart", "-f", "mp4", str(temporary),
        ])
        run_process(command, timeout=args.timeout, code="TRANSCODE_FAILED")

        output_metadata = probe_media(temporary, ffprobe)
        output_video, output_audio = get_streams(output_metadata)
        output_width = int(output_video.get("width", 0))
        output_height = int(output_video.get("height", 0))
        if (
            output_video.get("codec_name") != "h264"
            or min(output_width, output_height) < 2
            or max(output_width, output_height) > 1280
            or min(output_width, output_height) > 720
            or output_width % 2 != 0 or output_height % 2 != 0
            or (audio is not None and (output_audio is None or output_audio.get("codec_name") != "aac"))
        ):
            raise TranscodeError("INVALID_RESULT", "Encoded output did not match the required profile.")
        output_duration = duration_seconds(output_metadata)
        output_bytes = temporary.stat().st_size
        if output_bytes == 0:
            raise TranscodeError("INVALID_RESULT", "Encoded output is empty.")
        os.replace(temporary, destination)
        reserved = False
        return {
            "status": "SUCCEEDED",
            "input": str(source), "output": str(destination),
            "profile": "h264-720p-v1",
            "input_bytes": input_bytes, "output_bytes": output_bytes,
            "input_duration_seconds": round(input_duration, 3),
            "output_duration_seconds": round(output_duration, 3),
            "width": output_width, "height": output_height,
            "video_codec": output_video.get("codec_name"),
            "audio_codec": output_audio.get("codec_name") if output_audio else None,
            "elapsed_seconds": round(time.monotonic() - started, 3),
        }
    finally:
        for owned_path in (temporary, destination if reserved else None):
            if owned_path is not None:
                try:
                    owned_path.unlink(missing_ok=True)
                except OSError as exc:
                    print(f"Cleanup warning: {owned_path}: {exc}", file=sys.stderr)


def positive_int(value: str) -> int:
    number = int(value)
    if number <= 0:
        raise argparse.ArgumentTypeError("Value must be positive.")
    return number


def main() -> int:
    parser = argparse.ArgumentParser(description="Convert a local video to H.264 MP4 without AWS.")
    parser.add_argument("--input", required=True, help="Local MP4, MOV or WebM file")
    parser.add_argument("--output", required=True, help="New output .mp4 path; existing files are never overwritten")
    parser.add_argument("--timeout", type=positive_int, default=600, help="FFmpeg timeout in seconds (default: 600)")
    parser.add_argument("--ffmpeg-bin", default="ffmpeg", help="FFmpeg command or full executable path")
    parser.add_argument("--ffprobe-bin", default="ffprobe", help="FFprobe command or full executable path")
    args = parser.parse_args()
    try:
        result = transcode(args)
    except TranscodeError as exc:
        error = {"status": "FAILED", "code": exc.code, "message": str(exc)}
        if exc.details:
            error["details"] = exc.details
        print(json.dumps(error, ensure_ascii=True), file=sys.stderr)
        return 1
    except OSError as exc:
        print(json.dumps({"status": "FAILED", "code": "FILE_IO_ERROR", "message": str(exc)}, ensure_ascii=True), file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print(json.dumps({"status": "FAILED", "code": "INTERRUPTED", "message": "Cancelled by user."}), file=sys.stderr)
        return 130
    print(json.dumps(result, ensure_ascii=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
