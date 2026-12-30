"use client";

type Hypothesis = {
  id?: string; hypothesis: string; status: string; batch?: number; stop_reason?: string; evidence_refs?: number[]; assessment?: string;
};
type Batch = {
  batch: number;
  hypotheses: { hypothesis_id: string; status: string; stop_reason: string; questions: string[]; evidence_refs: number[]; tool_output_refs?: number[] }[];
};

const readable = (value: string) => value.replaceAll("_", " ");

export function HypothesisBatches({ hypotheses, batches }: { hypotheses: Hypothesis[]; batches?: Batch[] }) {
  if (!batches?.length) {
    return <ul className="mt-3 space-y-2 text-muted-foreground">{hypotheses.map((item, index) =>
      <li key={`${item.hypothesis}-${index}`}><strong className="capitalize">{readable(item.status)}</strong> · {item.hypothesis}</li>)}</ul>;
  }
  return <div className="mt-3 space-y-4">{batches.map((batch) => <section key={batch.batch}>
    <h4 className="font-semibold">Batch {batch.batch}</h4>
    <ul className="mt-2 space-y-3">{batch.hypotheses.map((item) => {
      const hypothesis = hypotheses.find((entry) => entry.id === item.hypothesis_id && entry.batch === batch.batch);
      return <li key={item.hypothesis_id} className="rounded-lg border border-white/10 p-3 text-muted-foreground">
        <p className="text-foreground">{hypothesis?.hypothesis || item.hypothesis_id}</p>
        <p className="mt-1"><span className="capitalize">{readable(item.status)}</span> · Stop: {readable(item.stop_reason)}</p>
        {hypothesis?.assessment && <p className="mt-1">Model interpretation: {hypothesis.assessment}</p>}
        <p className="mt-1">Cited evidence: {item.evidence_refs.length ? item.evidence_refs.map((index) =>
          <a className="mr-2 text-primary underline" href={`#case-evidence-${index}`} key={index}>#{index}</a>) : "none"}</p>
        {!!item.tool_output_refs?.length && <p className="mt-1">All tool outputs: {item.tool_output_refs.map((index) =>
          <a className="mr-2 text-primary underline" href={`#case-evidence-${index}`} key={index}>#{index}</a>)}</p>}
        {item.questions.length > 0 && <ul className="mt-2 list-disc space-y-1 pl-4">{item.questions.map((question, index) => <li key={index}>{question}</li>)}</ul>}
      </li>;
    })}</ul>
  </section>)}</div>;
}
