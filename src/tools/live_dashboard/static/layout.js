/* Compact architecture lanes with space reserved for expanded replica groups. */
(function (root, factory) {
  const api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  else root.PipelineLayout = api;
})(globalThis, function () {
  const HORIZONTAL_SCALE = 0.76;
  const VERTICAL_SCALE = 0.22;
  const HORIZONTAL_GAP = 24;
  const GROUP_GAP = 22;
  const REPLICA_GAP = 18;

  function nodeSize(record) {
    return {
      width: record.children ? 198 : 185,
      height: record.kind === "queue" || record.children ? 110 : 80,
    };
  }

  const coordinate = (record, axis) =>
    Number.isFinite(record.position?.[axis]) ? record.position[axis] : 0;

  function anchorsOf(records) {
    const anchors = new Map();
    for (const record of records) {
      const group = record.group || record.id;
      const anchor = anchors.get(group);
      if (anchor) {
        anchor.x = Math.min(anchor.x, coordinate(record, "x"));
        anchor.y = Math.min(anchor.y, coordinate(record, "y"));
        anchor.count += 1;
      } else {
        anchors.set(group, {
          x: coordinate(record, "x"),
          y: coordinate(record, "y"),
          count: 1,
        });
      }
    }
    return anchors;
  }

  function layoutKey(nodes, records) {
    const groups = new Set(nodes.map((node) => node.record.group));
    // Exclude status, labels and metrics: polling must never rearrange the view.
    return JSON.stringify([
      nodes
        .map(({ id, record }) => [id, record.group, nodeSize(record)])
        .sort(),
      records
        .filter((record) => groups.has(record.group))
        .map((record) => [
          record.id,
          record.group,
          coordinate(record, "x"),
          coordinate(record, "y"),
        ])
        .sort(),
    ]);
  }

  function compactLayout(nodes, records) {
    const anchors = anchorsOf(records);
    const groups = new Map();
    for (const node of nodes) {
      const group = node.record.group || node.record.id;
      if (!groups.has(group)) {
        const anchor = anchors.get(group) || {
          x: coordinate(node.record, "x"),
          y: coordinate(node.record, "y"),
          count: 1,
        };
        groups.set(group, { id: group, anchor, members: [] });
      }
      groups.get(group).members.push(node);
    }
    const slots = [...groups.values()].sort(
      (a, b) =>
        a.anchor.y - b.anchor.y ||
        a.anchor.x - b.anchor.x ||
        a.id.localeCompare(b.id),
    );
    const placed = [];
    const positions = new Map();
    for (const slot of slots) {
      slot.members.sort(
        (a, b) =>
          coordinate(a.record, "y") - coordinate(b.record, "y") ||
          a.id.localeCompare(b.id),
      );
      const sizes = slot.members.map((node) => nodeSize(node.record));
      const width = Math.max(...sizes.map((size) => size.width));
      const height =
        sizes.reduce((sum, size) => sum + size.height, 0) +
        REPLICA_GAP * (sizes.length - 1);
      const x = slot.anchor.x * HORIZONTAL_SCALE;
      const collapsedHeight = slot.anchor.count > 1 ? 110 : sizes[0].height;
      // Expansion starts where the collapsed card started, rather than opening
      // a gap around the average replica position and moving the whole stage.
      let top = slot.anchor.y * VERTICAL_SCALE - collapsedHeight / 2;
      for (const previous of placed) {
        // Control queues sit between normal lanes, so comparing x equality
        // alone would allow them to overlap their adjacent stage.
        if (
          Math.abs(x - previous.x) <
          (width + previous.width) / 2 + HORIZONTAL_GAP
        ) {
          top = Math.max(top, previous.bottom + GROUP_GAP);
        }
      }
      let cursor = top;
      slot.members.forEach((node, index) => {
        positions.set(node.id, { x, y: cursor + sizes[index].height / 2 });
        cursor += sizes[index].height + REPLICA_GAP;
      });
      placed.push({ x, width, bottom: top + height });
    }
    return positions;
  }

  return { nodeSize, layoutKey, compactLayout };
});
