"""Reproducible whole-page PNGs and two nonempty, ordered private inputs."""
from io import BytesIO
from zipfile import ZIP_STORED, ZipFile, ZipInfo

from core.workspace.medium_campaign.checks import digest, file_info, need


def inspect_image(image, angle):
    from PIL import Image
    need(image.mode == "RGB" and angle in (0, 90, 180, 270), "raster_format")
    aligned = image.rotate(angle, expand=True)
    aligned.thumbnail((2200, 2200), Image.Resampling.LANCZOS)
    return digest(image.tobytes()), digest(aligned.tobytes()), list(aligned.size)


def capture(batch, row, binding, image, frame):
    angle = frame["rotation_ccw"]
    rgb, model, size = inspect_image(image, angle)
    need(rgb == frame["original_rgb_sha256"] and frame["original_raster_px"] == list(image.size)
         and frame["layout_revision"] == binding["geometry"]["layout_revision"]
         and angle == binding["geometry"]["rotation_ccw"], "frame_changed")
    buffer = BytesIO()
    image.save(buffer, format="PNG")
    png = buffer.getvalue()
    token = digest(f"PATR-13/{batch['number']}/{digest(png)}".encode())[:32]
    return dict(row=row, binding=binding, frame=frame, model=model, model_size=size,
                member=f"{token}-r{angle}.png", sha256=digest(png)), png


def partition(mapping, images):
    keys = sorted(mapping)
    need(2 <= len(keys) <= 32 and set(keys) == set(images), "lane_population")
    middle = (len(keys)+1)//2
    inputs, pins, seen = {}, {}, set()
    for order, part in enumerate((keys[:middle], keys[middle:]), 1):
        output = BytesIO()
        members = {}
        with ZipFile(output, "w") as z:
            for key in part:
                item = mapping[key]
                info = ZipInfo(item["member"])
                info.create_system, info.external_attr, info.compress_type = 0, 32, ZIP_STORED
                need(digest(images[key]) == item["sha256"] and info.filename not in seen,
                     "member_duplicate_or_changed")
                seen.add(info.filename)
                members[info.filename] = item["sha256"]
                z.writestr(info, images[key])
        value = output.getvalue()
        tag = digest(value)[:32]
        pins[tag] = dict(order=order, files=members, sha256=digest(value))
        inputs[f"{tag}.bin"] = value
    need(len(pins) == 2, "lane_collision")
    return inputs, pins


def manifest(files):
    return {name: file_info(value) for name, value in files.items()}
