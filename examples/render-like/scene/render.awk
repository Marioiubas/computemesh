# Stand-in renderer: writes frame `frame` of the scene as a PPM (P3) image
# on stdout. Deterministic: the same inputs and frame number always give
# the same bytes, so a retried or duplicated task (at-least-once delivery)
# rewrites an identical file.
#
#   awk -v frame=7 -f render.awk scene.txt palette.txt > frame_7.ppm
FNR == 1 { file++ }
/^#/ || NF == 0 { next }
file == 1 { cfg[$1] = $2; next }
file == 2 { n++; R[n] = $1; G[n] = $2; B[n] = $3; next }
END {
    w = cfg["width"]; h = cfg["height"]; fr = cfg["frames"]
    rad = cfg["radius"]; amp = cfg["bounce"]
    ground = int(h * 0.8)
    t = (frame - 1) / fr
    # The ball moves left to right and bounces on the ground.
    cx = rad + t * (w - 2 * rad)
    s = sin(t * 3.14159265 * 3); if (s < 0) s = -s
    cy = ground - rad - s * amp
    ball = 4 + (frame - 1) % (n - 3)
    print "P3"; print w, h; print 255
    for (y = 0; y < h; y++) {
        line = ""
        for (x = 0; x < w; x++) {
            if (y >= ground) { r = R[3]; g = G[3]; b = B[3] }
            else {
                k = y / ground
                r = int(R[1] + (R[2] - R[1]) * k)
                g = int(G[1] + (G[2] - G[1]) * k)
                b = int(B[1] + (B[2] - B[1]) * k)
            }
            dx = x - cx; dy = y - cy
            if (dx * dx + dy * dy <= rad * rad) { r = R[ball]; g = G[ball]; b = B[ball] }
            # Soft shadow on the ground under the ball.
            else if (y >= ground && y < ground + 4 && dx * dx <= rad * rad) {
                r = int(r * 0.6); g = int(g * 0.6); b = int(b * 0.6)
            }
            line = line r " " g " " b (x + 1 < w ? " " : "")
        }
        print line
    }
}
