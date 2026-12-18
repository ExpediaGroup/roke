const ink = '#10273b',
  deep = '#091b2c',
  gold = '#ffc574',
  brass = '#c27845',
  light = '#fff6ba',
  teal = '#287178';
const tau = Math.PI * 2;
let c, seed;
function random() {
  seed = (seed * 16807) % 2147483647;
  return seed / 2147483647;
}
function rect(x, y, w, h, color) {
  c.fillStyle = color;
  c.fillRect(x, y, w, h);
}
function circle(x, y, r, color) {
  c.fillStyle = color;
  c.beginPath();
  c.arc(x, y, r, 0, tau);
  c.fill();
}
function line(x, y, u, v, w, color) {
  c.strokeStyle = color;
  c.lineWidth = w;
  c.beginPath();
  c.moveTo(x, y);
  c.lineTo(u, v);
  c.stroke();
}
function poly(color, ...points) {
  c.beginPath();
  for (let i = 0; i < points.length; i += 2) c.lineTo(points[i], points[i + 1]);
  c.closePath();
  c.fillStyle = color;
  c.fill();
}
function gradient(y, h, ...colors) {
  const g = c.createLinearGradient(0, y, 0, y + h);
  colors.forEach((s, i) => g.addColorStop(i / (colors.length - 1), s));
  return g;
}
function glow(x, y, r, color) {
  const g = c.createRadialGradient(x, y, 0, x, y, r);
  g.addColorStop(0, color);
  g.addColorStop(1, color.slice(0, 7) + '00');
  rect(x - r, y - r, 2 * r, 2 * r, g);
}
function local(x, y, angle, scale, draw) {
  c.save();
  c.translate(x, y);
  c.rotate(angle);
  c.scale(scale, scale);
  draw();
  c.restore();
}
function sky() {
  rect(0, 0, 1400, 630, gradient(0, 475, '#173656', '#506987', '#df8580', '#ffb576', '#ffedac'));
  for (let i = 0; i < 210; i++) circle(random() * 1400, random() * 220, random() * 1.25, '#ffefceac');
  glow(807, 295, 330, '#ffb342ee');
  circle(807, 295, 83, '#fff4bd');
  for (let i = 0; i < 35; i++) {
    const x = random() * 1600 - 100,
      y = 90 + random() * 270;
    const color = gradient(y - 45, 49, '#ffcf96', '#e88876aa', '#f8a47600');
    for (let j = 0; j < 10; j++) {
      c.beginPath();
      c.ellipse(x + j * 16, y, 15 + random() * 45, 4 + random() * 26, 0, 0, tau);
      c.fillStyle = color;
      c.fill();
    }
    rect(x - 40, y + 8, 260, 1, '#ffdbac88');
  }
  for (let layer = 0; layer < 3; layer++) {
    const color = ['#c57670', '#925c68', '#514764'][layer];
    for (let x = 0; x < 1400;) {
      const w = 12 + random() * 42,
        y = 310 + layer * 54 + random() * 84 - 70 * Math.cos(x / 197) ** 2;
      rect(x, y, w, 620 - y, color);
      if (random() < 0.45) {
        circle(x + w / 2, y, w / 2, color);
        rect(x + w / 2, y - w, 2, w, color);
      } else poly(color, x, y, x + w / 2, y - w * random() * 2, x + w, y);
      for (let j = 0; j < 6; j++) rect(x + random() * w, y + random() * 80, 2, 5, gold);
      x += w;
    }
  }
  rect(0, 490, 1400, 139, gradient(490, 139, '#514764', '#1b3046'));
  for (let x = 0; x < 1400; x += 116) {
    rect(x, 422, 116, 16, '#59405a');
    c.beginPath();
    c.arc(x + 58, 487, 52, Math.PI, tau);
    c.strokeStyle = '#59405a';
    c.lineWidth = 12;
    c.stroke();
    rect(x - 6, 487, 12, 140, '#59405a');
  }
}
function roof(x, y, w, h) {
  const peak = x + w / 2;
  rect(peak - 2, y - h - 30, 4, 40, ink);
  circle(peak, y - h - 30, 3, gold);
  poly(ink, x - 6, y, peak, y - h - 12, x + w + 6, y);
  poly(teal, x - 3, y, peak, y - h - 12, peak + w * 0.18, y);
  poly('#64aaa0', x - 3, y, peak, y - h - 12, x + w * 0.23, y);
  for (let j = 1; j < 5; j++) rect(x + (w * j) / 10, y - (h * j) / 5, w * (1 - j / 5), 2, '#0e273e88');
  rect(x - 7, y, w + 14, 7, deep);
  rect(x - 7, y, w + 14, 2, gold);
}
let powered = true;
function house(x, y, w) {
  rect(x, y, w, 600 - y, '#23394c');
  rect(x, y, w * 0.21, 600 - y, '#925050');
  rect(x, y, 3, 600 - y, gold);
  rect(x + w - 6, y, 6, 600 - y, deep);
  for (let v = y + 18; v < 494; v += 32) {
    rect(x, v + 17, w, 3, ink);
    for (let u = x + 10; u < x + w - 8; u += 15) {
      rect(u - 2, v - 4, 10, 19, deep);
      if (random() < 0.71) {
        const k = random();
        if (powered || u < 840) {
          rect(u, v, 6, 12, k > 0.6 ? light : gold);
          rect(u, v + 4, 6, 1, brass);
          if (k > 0.68) glow(u + 3, v + 6, 15, '#ff9e32aa');
        }
      }
    }
  }
  roof(x, y, w, w * (0.25 + random() * 0.75));
}
function tower() {
  house(296, 220, 114);
  rect(308, 143, 90, 95, ink);
  for (let i = 0; i < 6; i++) rect(314 + 14 * i, 157, 8, 43, brass);
  roof(302, 150, 102, 83);
  rect(284, 210, 138, 128, ink);
  for (const x of [284, 409]) {
    rect(x, 196, 13, 222, brass);
    rect(x + 3, 196, 6, 222, ink);
    roof(x, 196, 13, 22);
  }
  for (const y of [209, 327, 342, 398]) {
    rect(278, y, 150, 9, deep);
    rect(278, y, 150, 2, gold);
  }
  for (const [r, color] of [
    [56, brass],
    [53, deep],
    [49, gold],
    [45, ink],
    [42, light],
  ])
    circle(353, 272, r, color);
  for (let j = 0; j < 60; j++)
    local(353, 272, (j * tau) / 60, 1, () => rect(-1, -41, 2, j % 5 ? 4 : 10, ink));
}
function station(x, name) {
  rect(x - 106, 435, 212, 67, deep);
  for (let u = -100; u < 104; u += 20) {
    rect(x + u, 445, 14, 50, powered || x < 840 ? gold : ink);
    rect(x + u, 460, 14, 3, ink);
    rect(x + u + 6, 445, 2, 50, ink);
  }
  poly(ink, x - 128, 440, x - 92, 410, x + 92, 410, x + 128, 440);
  rect(x - 129, 438, 258, 3, gold);
  rect(x - 55, 411, 110, 23, brass);
  rect(x - 53, 413, 106, 19, deep);
  c.fillStyle = light;
  c.textAlign = 'center';
  c.font = 'bold 13px Georgia';
  c.fillText(name, x, 427);
}
function town() {
  for (const x of [45, 110, 952, 1010, 1350]) {
    const y = 170 + random() * 120;
    rect(x, y, 26, 350, ink);
    rect(x, y, 6, 330, brass);
    for (let v = y; v < 410; v += 36) rect(x - 3, v, 32, 5, '#a6614a');
  }
  for (let x = -40; x < 1450;) {
    const w = 58 + random() * 61;
    if (x < 540 || x > 810) house(x, 249 + random() * 145, w);
    x += w - 2;
  }
  tower();
  for (let x = -30; x < 1430; x += 72) if (x < 492 || x > 830) house(x, 363 + random() * 70, 76);
  station(198, 'W E S T');
  station(1190, 'E A S T');
  for (const x of [0, 840]) {
    rect(x, 523, 560, 108, deep);
    for (let j = x; j < x + 560; j += 112) {
      circle(j + 56, 610, 49, '#374258');
      circle(j + 56, 610, 43, '#152c43');
      rect(j + 13, 608, 86, 22, '#152c43');
      rect(j, 544, 5, 80, brass);
    }
    rect(x, 523, 560, 23, ink);
    rect(x, 523, 560, 4, gold);
    rect(x, 539, 560, 2, brass);
  }
}
function cog(x, y, r, angle) {
  local(x, y, angle, r / 50, () => {
    for (let j = 0; j < 20; j++) {
      c.rotate(tau / 20);
      rect(-5, -52, 10, 12, brass);
      rect(-4, -52, 8, 2, gold);
    }
    for (const [size, color] of [
      [45, gold],
      [43, brass],
      [36, ink],
      [33, deep],
    ])
      circle(0, 0, size, color);
    for (let j = 0; j < 8; j++) {
      c.rotate(tau / 8);
      rect(-3, 0, 6, 36, brass);
      circle(0, 39, 2, ink);
    }
    circle(0, 0, 13, gold);
    circle(0, 0, 10, brass);
    circle(0, 0, 5, deep);
  });
}
function bridge(x, side, lift) {
  local(x, 523, -side * lift * 1.04, 1, () => {
    c.scale(side, 1);
    rect(0, 0, 140, 36, deep);
    for (let j = 0; j < 140; j += 35) {
      line(j, 2, j + 17, 32, 4, brass);
      line(j + 17, 32, j + 35, 2, 4, brass);
    }
    rect(0, 0, 140, 4, gold);
    rect(0, 32, 140, 4, brass);
  });
  cog(x, 535, 32, side * lift * 2);
}
function train(x, t) {
  local(x, 522, 0, 1, () => {
    for (let i = 0; i < 2; i++) {
      const u = -157 - i * 82;
      rect(u, -34, 76, 27, '#ae3b29');
      rect(u - 2, -37, 80, 5, ink);
      for (let j = 0; j < 6; j++) rect(u + 5 + j * 11, -29, 7, 12, light);
    }
    rect(-82, -31, 76, 22, '#c94727');
    rect(-81, -45, 32, 35, '#932d23');
    rect(-86, -48, 42, 5, deep);
    rect(-75, -40, 17, 14, light);
    rect(-25, -48, 12, 23, deep);
    rect(-28, -49, 18, 5, brass);
    rect(-49, -32, 43, 5, gold);
    rect(-322, -11, 320, 5, deep);
    for (let j = 0; j < 3; j++)
      for (const u of [-14, -33, -62]) {
        const p = u - j * 82;
        circle(p, -8, 9, deep);
        circle(p, -8, 6, brass);
        circle(p, -8, 4, ink);
        circle(p + 3 * Math.cos(x / 9), -8 + 3 * Math.sin(x / 9), 1.6, light);
      }
    circle(-4, -21, 5, light);
    glow(-4, -21, 30, '#ffcf58ef');
    for (let j = 0; j < 21; j++) {
      const age = (t * 1.1 + j / 21) % 1;
      c.globalAlpha = 0.6 * (1 - age);
      circle(-19 - age * 115, -54 - age * 63 + Math.sin(j * 17) * age * 13, 5 + age * 18, '#fff3cf');
    }
    c.globalAlpha = 1;
  });
}
function commuter(t) {
  const x = 890 - ((t * 52) % 520);
  if (x > 870 || x < 395) return;
  c.save();
  c.beginPath();
  c.rect(586, 390, 278, 33);
  c.clip();
  for (let j = 0; j < 4; j++) {
    const u = x + 46 * j;
    rect(u, 402, 44, 19, '#553451');
    rect(u, 402, 44, 2, gold);
    for (let k = 0; k < 5; k++) rect(u + 3 + 8 * k, 407, 5, 8, light);
    circle(u + 7, 419, 3, ink);
    circle(u + 37, 419, 3, ink);
  }
  c.restore();
}
let backdrop, unlit, reflection, skyline;
export function paint(canvas, t, x, lift, reserve) {
  seed = 63;
  if (!backdrop) {
    skyline = canvas.cloneNode();
    c = skyline.getContext('2d');
    c.scale(1.5, 1.5);
    sky();
    const townSeed = seed;
    function landscape(power) {
      seed = townSeed;
      powered = power;
      const layer = canvas.cloneNode();
      c = layer.getContext('2d');
      c.scale(1.5, 1.5);
      town();
      if (!power) rect(840, 160, 560, 465, gradient(160, 360, '#06142600', '#06142688', '#061426bb'));
      return layer;
    }
    backdrop = landscape(true);
    unlit = landscape(false);
    reflection = canvas.cloneNode().getContext('2d');
  }
  c = canvas.getContext('2d');
  c.setTransform(1.5, 0, 0, 1.5, 0, 0);
  c.drawImage(skyline, 0, 0, 1400, 760);
  commuter(t);
  c.drawImage(backdrop, 0, 0, 1400, 760);
  if (reserve < 5) {
    c.globalAlpha = 1 - reserve / 5;
    c.drawImage(unlit, 0, 0, 1400, 760);
    c.globalAlpha = 1;
  }
  local(353, 272, t * 0.105, 1, () => rect(-2, -34, 4, 40, ink));
  local(353, 272, (t * 0.105) / 12 - 1, 1, () => rect(-3, -25, 6, 30, ink));
  circle(353, 272, 5, brass);
  for (let j = 0; j < 7; j++) {
    const u = 570 + ((t * 18 + j * 22) % 315),
      v = 183 + 14 * Math.sin(j * 8) + 8 * Math.cos(t + j);
    const wing = Math.sin(5 * t + j) * 5;
    line(u - 6, v - wing, u, v, 2, ink);
    line(u, v, u + 6, v - wing, 2, ink);
  }
  bridge(560, 1, lift);
  bridge(840, -1, lift);
  train(x, t);
  if (x < 100) train(x + 1800, t);
  for (const u of [541, 860]) {
    rect(u - 3, 466, 6, 58, deep);
    circle(u, 466, 12, ink);
    const color = lift ? '#ff4631' : '#69ffe1';
    circle(u, 466, 7, color);
    glow(u, 466, 29, color + 'cc');
  }
  for (const u of [55, 1345]) {
    cog(u, 521, 86, t * 0.33);
    cog(u === 55 ? 164 : 1236, 568, 40, -t * 0.71);
  }
  reflection.drawImage(canvas, 0, 0);
  for (let y = 0; y < 136; y += 2) {
    const shift = Math.sin(y * 21 + t * 3) * y * 0.11;
    c.drawImage(reflection.canvas, 0, (622 - y * 1.8) * 1.5, 2100, 4, shift, 624 + y, 1400, 2);
  }
  rect(0, 624, 1400, 136, gradient(624, 136, '#17537066', '#091b34ee'));
  seed = 63;
  for (let i = 0; i < 375; i++) {
    const u = random() * 1400,
      v = 625 + random() * 135;
    rect(u + 10 * Math.sin(t * 2 + i), v, random() * 38, 1.5, u > 550 && u < 840 ? '#ffbe7266' : '#65bbc050');
  }
  for (let j = 0; j < 75; j++) {
    const u = random() * 1400,
      v = 615 - ((random() * 240 + t * 12) % 240);
    circle(u + 15 * Math.sin(t + j), v, random() * 2, '#ffdc84aa');
  }
}
