const fs = require("fs");

const dir = process.argv[1].replace(/[^/]*$/, "");
const yaml = fs.readFileSync(dir + "grafana-operator.yaml", "utf8");
const operator = format.yaml([[{ line: yaml }, 1]])[0][0];

const namespace = process.env.NAMESPACE;
if (namespace) operator.spec.sources.forEach((source) => (source.namespace = namespace));

kubernetes.runtime.start();
const op = runtime.create(operator.metadata.name, operator.spec);
require("./grafana.js")(op);
op.onError((err) => {
  console.error(`${err.origin}: ${err.message}`);
  if (err.critical) exit(1);
});
op.start();
