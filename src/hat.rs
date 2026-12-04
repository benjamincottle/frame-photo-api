//! Santa hats, drawn onto a stored image before it is composed into a frame.
//!
//! The admin service finds heads when a photo is added and stores one entry per
//! head in `album.heads`: where the hat's brim should sit, how wide it is, how
//! far the head is tilted and which way the tip should flop. This module only
//! draws; it does not care whether a head belongs to a dog or a person.
//!
//! The hat is not a bitmap. It is a few shapes described by signed distance
//! functions in the hat's own coordinates, so every pixel is classified exactly
//! at any size and angle: no scaling or rotation artefacts, and a crisp outline
//! of constant thickness. Colours are palette indices, so nothing is dithered.

use serde::Deserialize;

/// Palette indices, matching the dithering palette in the admin service.
const BLACK: u8 = 0;
const WHITE: u8 = 1;
const RED: u8 = 4;

/// Outline thickness in display pixels, whatever the hat's size.
const OUTLINE_PX: f32 = 1.5;
/// Heads narrower than this are skipped: the hat would be a smudge.
const MIN_WIDTH_PX: f32 = 8.0;
/// A hat showing less than this fraction of its red cone is left off: at the
/// top edge of a close-up, all that would show is a strip of white brim.
const MIN_CONE_SHOWING: f32 = 0.1;

/// One head, in pixels of the stored image (600x448, or 300x448 for a
/// portrait). Other fields in the stored JSON (`kind`, `score`) are ignored.
#[derive(Debug, Clone, Copy, Deserialize)]
pub struct Head {
    /// Where the centre of the brim goes.
    pub x: f32,
    pub y: f32,
    /// Width of the brim.
    pub width: f32,
    /// Head tilt in radians, clockwise as seen; 0 is upright.
    pub roll: f32,
    /// Mirror the hat, so the tip flops to the left (it trails behind a face
    /// that looks right).
    #[serde(default)]
    pub flip: bool,
}

// --- the hat, in hat units ---------------------------------------------------
//
// Origin at the centre of the brim, `u` to the hat's right, `v` up, one unit
// is the brim width. The cone leans to the right (to the left when flipped)
// and ends in a pompom.

const BRIM_HALF: (f32, f32) = (0.5, 0.1);
const BRIM_RADIUS: f32 = 0.1;
const CONE: [(f32, f32); 3] = [(-0.40, 0.04), (0.40, 0.04), (0.56, 0.78)];
const POMPOM_RADIUS: f32 = 0.12;
/// Bounding box of all shapes, before the outline: (u_min, v_min, u_max, v_max).
const EXTENT: (f32, f32, f32, f32) = (-0.5, -0.1, 0.56 + 0.12, 0.78 + 0.12);
/// Bounding box of the cone.
const CONE_EXTENT: (f32, f32, f32, f32) = (-0.40, 0.04, 0.56, 0.78);

/// Layers from bottom to top, as (signed distance at `p`, fill colour).
fn layers(p: (f32, f32)) -> [(f32, u8); 3] {
    [
        (sd_triangle(p, CONE[0], CONE[1], CONE[2]), RED),
        (sd_rounded_box(p, BRIM_HALF, BRIM_RADIUS), WHITE),
        (sd_circle(p, CONE[2], POMPOM_RADIUS), WHITE),
    ]
}

/// Colour of the hat at `p`, or `None` where the hat is not. `outline` is the
/// outline thickness in hat units. Each layer gets its own outline, so a black
/// line also separates the brim and pompom from the cone.
fn hat_colour(p: (f32, f32), outline: f32) -> Option<u8> {
    layers(p)
        .iter()
        .rev()
        .find(|(distance, _)| *distance < outline)
        .map(|&(distance, fill)| if distance < 0.0 { fill } else { BLACK })
}

/// Draw a hat for each usable head. Returns how many heads were skipped,
/// either because their numbers are unusable or because `image` is not a
/// `width` x `height` packed 4-bit image (then nothing is drawn at all). Hats
/// left off because they would hardly show are not counted.
pub fn draw_hats(image: &mut [u8], width: usize, height: usize, heads: &[Head]) -> usize {
    if !width.is_multiple_of(2) || image.len() != width / 2 * height {
        return heads.len();
    }
    heads
        .iter()
        .filter(|head| matches!(draw_hat(image, width, height, head), Outcome::Unusable))
        .count()
}

enum Outcome {
    Drawn,
    OffFrame,
    Unusable,
}

/// A hat's position: maps between hat units and image pixels.
struct Placement {
    x: f32,
    y: f32,
    scale: f32,
    /// Image-space unit vectors of the hat's axes (image y points down).
    right: (f32, f32),
    up: (f32, f32),
    /// -1 when flipped: hat `u` runs the other way.
    mirror: f32,
}

impl Placement {
    fn new(head: &Head) -> Placement {
        let (sin, cos) = head.roll.sin_cos();
        Placement {
            x: head.x,
            y: head.y,
            scale: head.width,
            right: (cos, sin),
            up: (sin, -cos),
            mirror: if head.flip { -1.0 } else { 1.0 },
        }
    }

    fn to_image(&self, u: f32, v: f32) -> (f32, f32) {
        let u = u * self.mirror;
        (
            self.x + self.scale * (u * self.right.0 + v * self.up.0),
            self.y + self.scale * (u * self.right.1 + v * self.up.1),
        )
    }

    /// Hat coordinates of an image point.
    fn to_hat(&self, x: f32, y: f32) -> (f32, f32) {
        let dx = (x - self.x) / self.scale;
        let dy = (y - self.y) / self.scale;
        (
            (dx * self.right.0 + dy * self.right.1) * self.mirror,
            dx * self.up.0 + dy * self.up.1,
        )
    }

    /// The fraction of the visible red cone that lands inside the image,
    /// sampled on a grid.
    fn cone_showing(&self, width: usize, height: usize) -> f32 {
        const STEPS: usize = 32;
        let (u0, v0, u1, v1) = CONE_EXTENT;
        let (mut cone, mut shown) = (0u32, 0u32);
        for i in 0..STEPS {
            for j in 0..STEPS {
                let u = u0 + (u1 - u0) * (i as f32 + 0.5) / STEPS as f32;
                let v = v0 + (v1 - v0) * (j as f32 + 0.5) / STEPS as f32;
                if hat_colour((u, v), 0.0) != Some(RED) {
                    continue;
                }
                cone += 1;
                let (x, y) = self.to_image(u, v);
                if (0.0..width as f32).contains(&x) && (0.0..height as f32).contains(&y) {
                    shown += 1;
                }
            }
        }
        if cone == 0 {
            0.0
        } else {
            shown as f32 / cone as f32
        }
    }
}

fn usable(head: &Head, width: usize, height: usize) -> bool {
    let (w, h) = (width as f32, height as f32);
    [head.x, head.y, head.width, head.roll]
        .iter()
        .all(|v| v.is_finite())
        && head.width >= MIN_WIDTH_PX
        && head.width <= 2.0 * w.max(h)
        && (-w..2.0 * w).contains(&head.x)
        && (-h..2.0 * h).contains(&head.y)
}

fn draw_hat(image: &mut [u8], width: usize, height: usize, head: &Head) -> Outcome {
    if !usable(head, width, height) {
        return Outcome::Unusable;
    }
    let hat = Placement::new(head);
    if hat.cone_showing(width, height) < MIN_CONE_SHOWING {
        return Outcome::OffFrame;
    }
    let outline = OUTLINE_PX / hat.scale;

    // Visit only the pixels under the hat's rotated bounding box.
    let (u0, v0, u1, v1) = EXTENT;
    let corners = [
        hat.to_image(u0 - outline, v0 - outline),
        hat.to_image(u1 + outline, v0 - outline),
        hat.to_image(u0 - outline, v1 + outline),
        hat.to_image(u1 + outline, v1 + outline),
    ];
    let clamp = |value: f32, limit: usize| value.clamp(0.0, limit as f32) as usize;
    let x_min = clamp(
        corners.iter().map(|c| c.0).fold(f32::MAX, f32::min).floor(),
        width,
    );
    let x_max = clamp(
        corners.iter().map(|c| c.0).fold(f32::MIN, f32::max).ceil(),
        width,
    );
    let y_min = clamp(
        corners.iter().map(|c| c.1).fold(f32::MAX, f32::min).floor(),
        height,
    );
    let y_max = clamp(
        corners.iter().map(|c| c.1).fold(f32::MIN, f32::max).ceil(),
        height,
    );

    for y in y_min..y_max {
        for x in x_min..x_max {
            let p = hat.to_hat(x as f32 + 0.5, y as f32 + 0.5);
            if let Some(colour) = hat_colour(p, outline) {
                set_pixel(image, width, x, y, colour);
            }
        }
    }
    Outcome::Drawn
}

/// Two pixels per byte, the left one in the high nibble.
fn set_pixel(image: &mut [u8], width: usize, x: usize, y: usize, colour: u8) {
    let byte = &mut image[y * (width / 2) + x / 2];
    *byte = if x.is_multiple_of(2) {
        (*byte & 0x0F) | (colour << 4)
    } else {
        (*byte & 0xF0) | colour
    };
}

// --- signed distance functions ----------------------------------------------
//
// Negative inside, positive outside, zero on the edge, in the units of `p`.

fn length(x: f32, y: f32) -> f32 {
    (x * x + y * y).sqrt()
}

fn sd_circle(p: (f32, f32), centre: (f32, f32), radius: f32) -> f32 {
    length(p.0 - centre.0, p.1 - centre.1) - radius
}

/// A box centred on the origin with half-size `half` and corners rounded to
/// `radius`.
fn sd_rounded_box(p: (f32, f32), half: (f32, f32), radius: f32) -> f32 {
    let qx = p.0.abs() - half.0 + radius;
    let qy = p.1.abs() - half.1 + radius;
    length(qx.max(0.0), qy.max(0.0)) + qx.max(qy).min(0.0) - radius
}

fn sd_triangle(p: (f32, f32), a: (f32, f32), b: (f32, f32), c: (f32, f32)) -> f32 {
    let sub = |m: (f32, f32), n: (f32, f32)| (m.0 - n.0, m.1 - n.1);
    let dot = |m: (f32, f32), n: (f32, f32)| m.0 * n.0 + m.1 * n.1;
    let cross = |m: (f32, f32), n: (f32, f32)| m.0 * n.1 - m.1 * n.0;
    let edges = [(a, sub(b, a)), (b, sub(c, b)), (c, sub(a, c))];
    // Which way round the vertices go decides which side is inside.
    let winding = cross(sub(b, a), sub(c, a)).signum();
    let mut nearest_sq = f32::MAX;
    let mut inside = true;
    for (start, edge) in edges {
        let v = sub(p, start);
        let t = (dot(v, edge) / dot(edge, edge)).clamp(0.0, 1.0);
        let to_edge = (v.0 - edge.0 * t, v.1 - edge.1 * t);
        nearest_sq = nearest_sq.min(dot(to_edge, to_edge));
        inside &= winding * cross(edge, v) >= 0.0;
    }
    let distance = nearest_sq.sqrt();
    if inside { -distance } else { distance }
}

#[cfg(test)]
mod tests {
    use super::*;

    const W: usize = 300;
    const H: usize = 448;
    const GREEN: u8 = 2;

    fn green_image() -> Vec<u8> {
        vec![GREEN << 4 | GREEN; W / 2 * H]
    }

    fn pixel(image: &[u8], x: usize, y: usize) -> u8 {
        let byte = image[y * (W / 2) + x / 2];
        if x.is_multiple_of(2) {
            byte >> 4
        } else {
            byte & 0x0F
        }
    }

    /// The image pixel under hat coordinates (u, v) for `head`.
    fn under(head: &Head, u: f32, v: f32) -> (usize, usize) {
        let u = if head.flip { -u } else { u };
        let (sin, cos) = head.roll.sin_cos();
        let x = head.x + head.width * (u * cos + v * sin);
        let y = head.y + head.width * (u * sin - v * cos);
        (x as usize, y as usize)
    }

    fn upright() -> Head {
        Head {
            x: 150.0,
            y: 200.0,
            width: 100.0,
            roll: 0.0,
            flip: false,
        }
    }

    #[test]
    fn upright_hat_has_brim_cone_and_pompom() {
        let head = upright();
        let mut image = green_image();
        assert_eq!(draw_hats(&mut image, W, H, &[head]), 0);
        let at = |u, v| {
            let (x, y) = under(&head, u, v);
            pixel(&image, x, y)
        };
        assert_eq!(at(0.0, 0.0), WHITE, "brim");
        assert_eq!(at(-0.45, 0.0), WHITE, "brim end");
        assert_eq!(at(0.1, 0.4), RED, "cone");
        assert_eq!(at(0.56, 0.78), WHITE, "pompom");
        assert_eq!(at(-0.4, 0.6), GREEN, "outside, left of the cone");
        assert_eq!(at(0.0, -0.3), GREEN, "below the brim");
        // Just above the brim, the brim's outline crosses the cone.
        assert_eq!(at(0.0, BRIM_HALF.1 + 0.01), BLACK, "outline");
    }

    #[test]
    fn hat_points_the_way_the_head_tilts() {
        // Upside down: the cone ends up below the brim in the image.
        let head = Head {
            roll: std::f32::consts::PI,
            ..upright()
        };
        let mut image = green_image();
        draw_hats(&mut image, W, H, &[head]);
        let (x, y) = under(&head, 0.2, 0.4);
        assert!(y > 200, "cone is below the brim");
        assert_eq!(pixel(&image, x, y), RED);
        let (x, y) = under(&upright(), 0.2, 0.4);
        assert_eq!(
            pixel(&image, x, y),
            GREEN,
            "nothing where an upright cone would be"
        );
    }

    #[test]
    fn flipped_hat_leans_the_other_way() {
        let head = Head {
            flip: true,
            ..upright()
        };
        let mut image = green_image();
        assert_eq!(draw_hats(&mut image, W, H, &[head]), 0);
        // The pompom is now up and to the left of the brim's centre.
        let (x, y) = under(&head, 0.56, 0.78);
        assert!(x < 150);
        assert_eq!(pixel(&image, x, y), WHITE, "pompom");
        let (x, y) = under(&upright(), 0.56, 0.78);
        assert_eq!(pixel(&image, x, y), GREEN, "no pompom on the right");
    }

    #[test]
    fn hat_mostly_off_the_top_is_left_off() {
        // Brim on the top edge: the cone would be entirely above the image.
        let off = Head {
            y: 3.0,
            ..upright()
        };
        let mut image = green_image();
        assert_eq!(draw_hats(&mut image, W, H, &[off]), 0, "not an error");
        assert_eq!(image, green_image(), "and nothing drawn");
        // Lower, with half the cone showing, it is drawn.
        let half = Head {
            y: 45.0,
            ..upright()
        };
        draw_hats(&mut image, W, H, &[half]);
        assert_ne!(image, green_image());
    }

    #[test]
    fn only_the_hat_is_touched() {
        let mut image = green_image();
        draw_hats(&mut image, W, H, &[upright()]);
        let changed: Vec<(usize, usize)> = (0..H)
            .flat_map(|y| (0..W).map(move |x| (x, y)))
            .filter(|&(x, y)| pixel(&image, x, y) != GREEN)
            .collect();
        assert!(!changed.is_empty());
        // Everything changed lies inside the hat's extent plus outline.
        for (x, y) in changed {
            let u = (x as f32 + 0.5 - 150.0) / 100.0;
            let v = (200.0 - (y as f32 + 0.5)) / 100.0;
            assert!((EXTENT.0 - 0.02..=EXTENT.2 + 0.02).contains(&u), "u {u}");
            assert!((EXTENT.1 - 0.02..=EXTENT.3 + 0.02).contains(&v), "v {v}");
        }
    }

    #[test]
    fn hats_are_clipped_at_the_edges() {
        // Brim centred on the left edge; and upside down in the bottom right
        // corner, running off the right and bottom edges.
        let left = Head {
            x: 0.0,
            y: 300.0,
            ..upright()
        };
        let corner = Head {
            x: W as f32 - 1.0,
            y: H as f32 - 60.0,
            roll: std::f32::consts::PI,
            flip: true,
            ..upright()
        };
        for head in [left, corner] {
            let mut image = green_image();
            assert_eq!(draw_hats(&mut image, W, H, &[head]), 0);
            assert_ne!(image, green_image(), "{head:?} drawn");
        }
    }

    #[test]
    fn unusable_heads_are_skipped() {
        let bad = [
            Head {
                x: f32::NAN,
                ..upright()
            },
            Head {
                roll: f32::INFINITY,
                ..upright()
            },
            Head {
                width: 0.0,
                ..upright()
            },
            Head {
                width: 1e9,
                ..upright()
            },
            Head {
                x: -1e6,
                ..upright()
            },
            Head {
                y: 1e6,
                ..upright()
            },
        ];
        let mut image = green_image();
        assert_eq!(draw_hats(&mut image, W, H, &bad), bad.len());
        assert_eq!(image, green_image());
    }

    #[test]
    fn wrong_sized_image_is_left_alone() {
        let mut short = vec![0x22; W / 2 * H - 1];
        assert_eq!(draw_hats(&mut short, W, H, &[upright()]), 1);
        assert!(short.iter().all(|&b| b == 0x22));
        let mut odd = vec![0x22; 151 * H];
        assert_eq!(draw_hats(&mut odd, 301, H, &[upright()]), 1);
    }

    #[test]
    fn heads_deserialise_ignoring_extra_fields() {
        let heads: Vec<Head> = serde_json::from_str(
            r#"[{"kind":"dog","x":1.5,"y":2,"width":30,"roll":-0.1,"flip":true,"score":0.9},
                {"x":1.5,"y":2,"width":30,"roll":-0.1}]"#,
        )
        .unwrap();
        assert_eq!(heads.len(), 2);
        assert_eq!(heads[0].width, 30.0);
        assert!(heads[0].flip);
        assert!(!heads[1].flip, "flip defaults to false");
    }

    #[test]
    fn triangle_distance_signs() {
        let (a, b, c) = ((0.0, 0.0), (1.0, 0.0), (0.0, 1.0));
        assert!(sd_triangle((0.2, 0.2), a, b, c) < 0.0);
        assert!(sd_triangle((1.0, 1.0), a, b, c) > 0.0);
        // Same result whichever way round the vertices are listed.
        assert_eq!(
            sd_triangle((0.2, 0.2), a, c, b),
            sd_triangle((0.2, 0.2), a, b, c)
        );
        assert!((sd_triangle((0.5, -0.5), a, b, c) - 0.5).abs() < 1e-6);
    }
}
