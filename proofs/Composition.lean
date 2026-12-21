import Std

/- One stream within one epoch, after validation and ordered gap repair.
   A relay can add evidence (a higher head, or a veto) but cannot erase it.
   The application fold and readiness predicate are arbitrary pure functions.
   Commit-time expiry is checked independently of eligibility at evaluation. -/
namespace Composition

structure Evidence where
  head : Nat
  valid : Bool
  deriving Repr, DecidableEq

def combine (a b : Evidence) : Evidence :=
  ⟨max a.head b.head, a.valid && b.valid⟩

theorem assoc (a b c : Evidence) :
    combine (combine a b) c = combine a (combine b c) := by
  simp [combine, Nat.max_assoc, Bool.and_assoc]

theorem preserve (a : Evidence) : combine a a = a := by
  simp [combine]

theorem dominates (a b : Evidence) :
    a.head ≤ (combine a b).head ∧
    ((combine a b).valid = true → a.valid = true ∧ b.valid = true) := by
  simp [combine, Nat.le_max_left]

structure Row (α : Type) where
  seq : Nat
  payload : α
  stamp : Evidence
  fresh : Bool

structure State (σ : Type) where
  cursor : Nat
  known : Nat
  model : σ
  -- Reverse chronological order, preserving the model at every decision.
  decisions : List (Nat × σ)

variable {α σ : Type}

def forward (path : List Evidence) (r : Row α) : Row α :=
  { r with stamp := path.foldl combine r.stamp }

theorem pathAppend (r : Row α) (xs ys : List Evidence) :
    forward (xs ++ ys) r = forward ys (forward xs r) := by
  simp [forward]

theorem pathSafe (e : Evidence) (path : List Evidence) :
    e.head ≤ (path.foldl combine e).head ∧
    ((path.foldl combine e).valid = true → e.valid = true) := by
  induction path generalizing e with
  | nil => simp
  | cons x xs ih =>
    obtain ⟨h, v⟩ := ih (combine e x)
    exact ⟨Nat.le_trans (dominates e x).1 h, fun ok => ((dominates e x).2 (v ok)).1⟩

def Eligible (s : State σ) (r : Row α) (ready : Bool) : Prop :=
  r.seq = s.cursor + 1 ∧ r.seq = max s.known r.stamp.head ∧
  r.stamp.valid = true ∧ r.fresh = true ∧ ready = true

instance (s : State σ) (r : Row α) (ready : Bool) : Decidable (Eligible s r ready) := by
  unfold Eligible
  infer_instance

-- Every validated row carries evidence at least as high as its own ID.
theorem noAmplification (s : State σ) (r : Row α) (path : List Evidence) (ready : Bool)
    (bound : r.seq ≤ r.stamp.head)
    (ok : Eligible s (forward path r) ready) : Eligible s r ready := by
  obtain ⟨le, valid⟩ := pathSafe r.stamp path
  unfold Eligible forward at *
  simp only at ok
  exact ⟨ok.1, by have := ok.2.1; omega, valid ok.2.2.1, ok.2.2.2⟩

variable (update : σ → α → σ) (ready : σ → Bool)

def step (s : State σ) (r : Row α) : State σ :=
  let h := max s.known r.stamp.head
  if r.seq = s.cursor + 1 then
    let m := update s.model r.payload
    ⟨r.seq, h, m, if Eligible s r (ready m) then (r.seq, m) :: s.decisions else s.decisions⟩
  else { s with known := h }

theorem noIntermediate (s : State σ) (r : Row α) (earlier : r.seq < r.stamp.head) :
    (step update ready s r).decisions = s.decisions := by
  have h : ∀ b, ¬Eligible s r b := by
    intro b ok
    have := ok.2.1
    omega
  simp [step, h]
  split <;> rfl

-- Relays may observe less or repeat the same progress. They cannot veto a valid
-- row if exact trace equivalence is required. A veto only permits suppression.
def Transparent (r : Row α) (path : List Evidence) : Prop :=
  ∀ x ∈ path, x.head ≤ r.stamp.head ∧ x.valid = true

theorem transparentRow (r : Row α) (path : List Evidence)
    (ok : Transparent r path) : forward path r = r := by
  induction path with
  | nil => rfl
  | cons x xs ih =>
    obtain ⟨le, valid⟩ := ok x (by simp)
    have same : combine r.stamp x = r.stamp := by simp [combine, Nat.max_eq_left le, valid]
    have tail := ih (fun e h => ok e (List.mem_cons_of_mem _ h))
    simpa [forward, same] using tail

-- Each row can take a different number of hops. The receiving end may split the
-- ordered rows into arbitrary batches. Equality includes the entire decision trace.
def route (hops : Row α → List Evidence) (rows : List (Row α)) :=
  rows.map (fun r => forward (hops r) r)

theorem compose (s : State σ) (hops : Row α → List Evidence)
    (batches : List (List (Row α)))
    (ok : ∀ r, Transparent r (hops r)) :
    batches.foldl (fun t xs => (route hops xs).foldl (step update ready) t) s =
    batches.flatten.foldl (step update ready) s := by
  have eq : ∀ xs, route hops xs = xs := by
    intro xs
    induction xs with
    | nil => rfl
    | cons r rs ih => simp [route] at ih ⊢; exact ⟨transparentRow r (hops r) (ok r), ih⟩
  induction batches generalizing s with
  | nil => rfl
  | cons b bs ih => simp only [List.foldl_cons, List.flatten_cons, List.foldl_append]; rw [ih, eq]

-- The same fold can be subject to stricter, row-specific constraints. In particular,
-- progress learned on a *previous* row must constrain the entire suffix.
structure Refines (s t : State σ) : Prop where
  cursor : s.cursor = t.cursor
  model : s.model = t.model
  known : s.known ≤ t.known
  trace : t.decisions.Sublist s.decisions

structure Restricts (r d : Row α) : Prop where
  seq : r.seq = d.seq
  payload : r.payload = d.payload
  known : r.stamp.head ≤ d.stamp.head
  valid : d.stamp.valid = true → r.stamp.valid = true
  fresh : d.fresh = true → r.fresh = true

theorem refinedStep {s t : State σ} {r d : Row α}
    (ok : Refines s t) (ev : Restricts r d) (bound : r.seq ≤ r.stamp.head) :
    Refines (step update ready s r) (step update ready t d) := by
  have heads : max s.known r.stamp.head ≤ max t.known d.stamp.head := by
    have := ok.known
    have := ev.known
    omega
  have permit (b : Bool) (yes : Eligible t d b) : Eligible s r b := by
    obtain ⟨next, atHead, valid, fresh, warm⟩ := yes
    have := ev.seq
    exact ⟨by rw [ok.cursor, ev.seq, next], by omega, ev.valid valid, ev.fresh fresh, warm⟩
  by_cases next : r.seq = s.cursor + 1
  · have dn : d.seq = t.cursor + 1 := by rw [← ev.seq, ← ok.cursor, next]
    simp only [step, if_pos next, if_pos dn]
    refine ⟨ev.seq, by rw [ok.model, ev.payload], heads, ?_⟩
    simp only [← ev.seq, ← ok.model, ← ev.payload]
    split
    · rename_i yes
      rw [if_pos (permit _ yes)]
      exact ok.trace.cons₂ _
    · split
      · exact ok.trace.cons _
      · exact ok.trace
  · have dn : d.seq ≠ t.cursor + 1 := by rw [← ev.seq, ← ok.cursor]; exact next
    simp only [step, if_neg next, if_neg dn]
    exact ⟨ok.cursor, ok.model, heads, ok.trace⟩

-- Arbitrarily long paths and traces. A stronger relay can suppress decisions,
-- but it cannot create one, reorder them or change the model at a surviving ID.
theorem traceRefinement (rows : List (Row α)) (relay : Row α → Row α)
    (bound : ∀ r ∈ rows, r.seq ≤ r.stamp.head)
    (ev : ∀ r ∈ rows, Restricts r (relay r))
    {s t : State σ} (init : Refines s t) :
    Refines (rows.foldl (step update ready) s)
      ((rows.map relay).foldl (step update ready) t) := by
  induction rows generalizing s t with
  | nil => exact init
  | cons r rs ih =>
    exact ih (fun x h => bound x (List.mem_cons_of_mem _ h))
      (fun x h => ev x (List.mem_cons_of_mem _ h))
      (refinedStep update ready init (ev r (by simp)) (bound r (by simp)))

theorem routeRefinement (rows : List (Row α)) (hops : Row α → List Evidence)
    (bound : ∀ r ∈ rows, r.seq ≤ r.stamp.head) (s : State σ) :
    Refines (rows.foldl (step update ready) s)
      ((route hops rows).foldl (step update ready) s) := by
  apply traceRefinement update ready rows _ bound _ (s := s) (t := s)
    ⟨rfl, rfl, Nat.le_refl _, List.Sublist.refl _⟩
  intro r _
  have h := pathSafe r.stamp (hops r)
  exact ⟨rfl, rfl, h.1, h.2, id⟩

def allowed (active issued head seq age ttl uncertainty : Nat) (healthy ready : Bool) : Bool :=
  decide (issued = active ∧ seq = head ∧ uncertainty ≤ age ∧ age + uncertainty ≤ ttl ∧
    healthy = true ∧ ready = true)

theorem commitFence (active issued head seq age ttl uncertainty : Nat) (healthy ready : Bool)
    (ok : allowed active issued head seq age ttl uncertainty healthy ready = true) :
    issued = active ∧ seq = head ∧ age + uncertainty ≤ ttl ∧ healthy = true ∧ ready = true := by
  simp [allowed] at ok
  exact ⟨ok.1, ok.2.1, ok.2.2.2⟩

#print axioms assoc
#print axioms pathAppend
#print axioms noAmplification
#print axioms noIntermediate
#print axioms compose
#print axioms traceRefinement
#print axioms routeRefinement
#print axioms commitFence

-- Generate shared cases including stronger relay evidence and a stale sink.
def vector (seq h relay valid fresh : Nat) : Nat :=
  let r : Row Nat := ⟨seq, seq, ⟨h, true⟩, fresh == 1⟩
  let s : State Nat := ⟨seq-1, seq-1, 0, []⟩
  let f := forward [⟨relay, valid == 1⟩] r
  ((step (· + ·) (fun _ => true) s f).decisions.head?.map Prod.fst).getD 0
-- Head evidence learned on row 103 persists even if rows 104..107 carry less.
-- The bit mask records every eligible decision, including intermediate ones.
def trace (head relay veto stale : Nat) : Nat × Nat × Nat :=
  let init : State Nat := ⟨102, 102, 0, []⟩
  let rows := [103,104,105,106,107].map fun n =>
    let r : Row Nat := ⟨n, n, ⟨if n == 103 then head else n, true⟩, n != stale⟩
    forward [⟨if n == 103 then relay else n, n != veto⟩] r
  let s := rows.foldl (step (· + ·) (fun _ => true)) init
  let mask := s.decisions.foldl (fun m d => m + 2^(d.1-103)) 0
  (s.known, mask, s.model)
end Composition

def main : IO Unit := do
  for seq in [103:108] do
    for head in [seq:110] do
      for relay in [102:111] do
        for valid in [:2] do
          for fresh in [:2] do
            let y := Composition.vector seq head relay valid fresh
            IO.println s!"{seq},{head},{relay},{valid},{fresh},{y}"

  for h in [103:109] do
    for r in [102,104,105,107,109] do
      for v in [0,104,107] do
        for f in [0,105,107] do
          let (known,mask,model) := Composition.trace h r v f
          IO.println s!"trace,{h},{r},{v},{f},{known},{mask},{model}"
