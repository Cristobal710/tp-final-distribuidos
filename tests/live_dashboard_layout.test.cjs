const test = require("node:test");
const assert = require("node:assert/strict");
const {
  compactLayout,
  layoutKey,
  nodeSize,
} = require("../src/tools/live_dashboard/static/layout.js");

function replicas(group, x, y, count = 3, kind = "service") {
  return Array.from({ length: count }, (_, index) => ({
    id: `${group}_${index}`,
    group,
    kind,
    status: "responding",
    position: { x, y: y + index * 110 },
  }));
}

function visible(records, expanded = []) {
  const groups = new Map();
  for (const record of records) {
    if (!groups.has(record.group)) groups.set(record.group, []);
    groups.get(record.group).push(record);
  }
  return [...groups].flatMap(([group, children]) =>
    children.length > 1 && !expanded.includes(group)
      ? [{ id: `g:${group}`, record: { ...children[0], children } }]
      : children.map((record) => ({ id: `n:${record.id}`, record })),
  );
}

function assertNoOverlap(nodes, positions) {
  for (let i = 0; i < nodes.length; i++) {
    for (let j = i + 1; j < nodes.length; j++) {
      const a = positions.get(nodes[i].id);
      const b = positions.get(nodes[j].id);
      const sizeA = nodeSize(nodes[i].record);
      const sizeB = nodeSize(nodes[j].record);
      assert.ok(
        Math.abs(a.x - b.x) >= (sizeA.width + sizeB.width) / 2 + 1 ||
          Math.abs(a.y - b.y) >= (sizeA.height + sizeB.height) / 2 + 1,
        `${nodes[i].id} overlaps ${nodes[j].id}`,
      );
    }
  }
}

const pipeline = [
  ...replicas("image_cache", 2700, -600),
  ...replicas("join_q3", 2700, 200),
  ...replicas("top20", 2700, 950),
  ...replicas("comparator", 2700, 1700),
  ...replicas("images", 1800, -600, 1, "queue"),
  ...replicas("downloader", 2100, -600),
];

test("compact lanes are closer while cards remain separated", () => {
  const nodes = visible(pipeline);
  const positions = compactLayout(nodes, pipeline);
  const images = positions.get("n:images_0");
  const downloader = positions.get("g:downloader");
  assert.ok(downloader.x - images.x < 300);
  const cache = positions.get("g:image_cache");
  const join = positions.get("g:join_q3");
  assert.ok(join.y - cache.y < 800);
  assertNoOverlap(nodes, positions);
});

test("expanding a group pushes its neighbors and collapse restores their positions", () => {
  const grouped = visible(pipeline);
  const before = compactLayout(grouped, pipeline);
  const expanded = visible(pipeline, ["image_cache"]);
  const after = compactLayout(expanded, pipeline);
  assert.ok(after.get("g:join_q3").y > before.get("g:join_q3").y + 100);
  assert.equal(after.get("g:downloader").y, before.get("g:downloader").y);
  assertNoOverlap(expanded, after);
  assert.deepEqual(compactLayout(grouped, pipeline), before);
});

test("two expanded groups reserve full stacks and reclaim space independently", () => {
  const both = visible(pipeline, ["image_cache", "join_q3"]);
  const positions = compactLayout(both, pipeline);
  assertNoOverlap(both, positions);
  const onlyJoin = visible(pipeline, ["join_q3"]);
  const reclaimed = compactLayout(onlyJoin, pipeline);
  assert.ok(reclaimed.get("n:join_q3_0").y < positions.get("n:join_q3_0").y);
  assert.ok(reclaimed.get("g:top20").y < positions.get("g:top20").y);
  assertNoOverlap(onlyJoin, reclaimed);
});

test("control queues between columns cannot overlap neighboring cards", () => {
  const records = [
    ...pipeline,
    ...replicas("control_downloader", 2320, -220, 4, "queue"),
    ...replicas("queue_cache", 2400, -600, 1, "queue"),
  ];
  for (const groups of [
    [],
    ["downloader", "control_downloader", "image_cache"],
  ]) {
    const nodes = visible(records, groups);
    assertNoOverlap(nodes, compactLayout(nodes, records));
  }
});

test("status updates never change the layout key; topology changes do", () => {
  const nodes = visible(pipeline);
  const initial = layoutKey(nodes, pipeline);
  const changed = structuredClone(pipeline);
  changed[0].status = "unresponsive";
  changed[0].label = "A changed live label";
  changed[0].metrics = { ready: 99999 };
  assert.equal(layoutKey(visible(changed), changed), initial);
  assert.notEqual(
    layoutKey(visible(changed, ["image_cache"]), changed),
    initial,
  );
  const added = [...pipeline, ...replicas("new_stage", 3000, 0, 1)];
  assert.notEqual(layoutKey(visible(added), added), initial);
});

test("canonical anchors remain stable under reordered or differently averaged replicas", () => {
  const nodes = visible(pipeline);
  const before = compactLayout(nodes, pipeline);
  const reordered = [...pipeline].reverse();
  const adjusted = visible(reordered).map((node) => ({
    ...node,
    record: {
      ...node.record,
      position: node.record.children
        ? { x: 9999, y: 9999 }
        : node.record.position,
    },
  }));
  assert.deepEqual(compactLayout(adjusted, reordered), before);
  assert.equal(
    layoutKey(visible(reordered), reordered),
    layoutKey(nodes, pipeline),
  );
});
