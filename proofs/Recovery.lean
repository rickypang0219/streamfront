import Std

/- One immutable stream, one epoch. The parser supplies a validated contiguous
   prefix and an external clock supplies freshness. A failed validation supplies
   no new prefix. No monotonicity assumptions on announcements or duplicates. -/
namespace Recovery

structure State where
  cursor : Nat
  head : Nat
  decided : Nat
  deriving Repr, DecidableEq

structure Input where
  announced : Nat
  through : Nat
  verified : Bool
  healthy : Bool
  fresh : Bool

def Valid (s : State) : Prop := s.decided ≤ s.cursor ∧ s.cursor ≤ s.head

def head (s : State) (i : Input) := max s.head i.announced

def cursor (s : State) (i : Input) :=
  if i.verified = true ∧ s.cursor < i.through ∧ i.through ≤ head s i
  then i.through else s.cursor

def Ready (s : State) (i : Input) :=
  s.cursor < cursor s i ∧ cursor s i = head s i ∧ i.healthy = true ∧ i.fresh = true

instance (s : State) (i : Input) : Decidable (Ready s i) := by
  unfold Ready
  infer_instance

def signal (s : State) (i : Input) : Option Nat :=
  if Ready s i then some (head s i) else none

def step (s : State) (i : Input) : State :=
  ⟨cursor s i, head s i, if Ready s i then head s i else s.decided⟩

theorem monotone (s : State) (i : Input) :
    s.cursor ≤ (step s i).cursor ∧ s.head ≤ (step s i).head := by
  simp only [step, cursor, head]
  split <;> omega

theorem invariant (s : State) (i : Input) (h : Valid s) : Valid (step s i) := by
  have bounds : s.cursor ≤ cursor s i ∧ cursor s i ≤ head s i := by
    unfold Valid at h
    unfold cursor head
    split <;> omega
  unfold Valid at *
  simp only [step]
  split
  · rename_i r
    exact ⟨Nat.le_of_eq r.2.1.symm, bounds.2⟩
  · exact ⟨Nat.le_trans h.1 bounds.1, bounds.2⟩

theorem reachable (s : State) (xs : List Input) (h : Valid s) :
    Valid (xs.foldl step s) ∧ s.cursor ≤ (xs.foldl step s).cursor := by
  induction xs generalizing s with
  | nil => exact ⟨h, Nat.le_refl _⟩
  | cons i rest ih =>
    have r := ih (step s i) (invariant s i h)
    exact ⟨r.1, Nat.le_trans (monotone s i).1 r.2⟩

theorem currentOnly (s : State) (i : Input) (n : Nat) (h : signal s i = some n) :
    i.verified = true ∧ i.healthy = true ∧ i.fresh = true ∧
    n = max s.head i.announced ∧ s.cursor < n ∧ (step s i).cursor = n := by
  unfold signal at h
  split at h
  · rename_i r
    have eq := Option.some.inj h
    obtain ⟨adv,done,health,age⟩ := r
    have v : i.verified = true := by
      unfold cursor at adv
      split at adv
      · exact ‹_ ∧ _ ∧ _›.1
      · omega
    exact ⟨v, health, age, eq.symm, by omega, done.trans eq⟩
  · contradiction

theorem noRepeat (s : State) (i j : Input) (xs : List Input) (n m : Nat)
    (valid : Valid s) (a : signal s i = some n)
    (b : signal (xs.foldl step (step s i)) j = some m) : n < m := by
  have prev := (currentOnly s i n a).2.2.2.2.2
  have later := (reachable _ xs (invariant s i valid)).2
  have nxt := (currentOnly _ j m b).2.2.2.2.1
  omega

theorem catchUp (s : State) (i : Input)
    (a : s.cursor < head s i) (b : i.through = head s i)
    (c : i.verified = true) (d : i.healthy = true) (e : i.fresh = true) :
    signal s i = some (head s i) := by
  simp [signal, Ready, cursor, a, b, c, d, e]

theorem chunking {S A : Type} (update : S → A → S) (s : S) (xs ys : List A) :
    (xs ++ ys).foldl update s = ys.foldl update (xs.foldl update s) :=
  List.foldl_append

-- One slot includes arrivals, then service. Rates use bytes per slot.
def backlog (q arrivals service : Nat) := q + arrivals - service

theorem overload (q a b : Nat) (low : b ≤ a) : q ≤ backlog q a b := by
  unfold backlog
  omega

def afterSlots (a b : Nat) : Nat → Nat → Nat
  | 0, q => q
  | k+1, q => afterSlots a b k (backlog q a b)

theorem drains (q a b : Nat) (slack : a < b) :
    ∃ k : Nat, afterSlots a b k q = 0 := by
  induction q using Nat.strongRecOn with
  | ind q ih =>
    by_cases h : q = 0
    · exact ⟨0,h⟩
    · have lt : backlog q a b < q := by unfold backlog; omega
      obtain ⟨k,hk⟩ := ih _ lt
      exact ⟨k+1,hk⟩

#print axioms chunking
#print axioms overload
#print axioms noRepeat
#print axioms currentOnly
#print axioms reachable
#print axioms catchUp
#print axioms drains
end Recovery

-- Every subset of 106..111, with or without a 112 heartbeat and with two ages.
-- Entries are (mask, heard, fresh, expected cursor, expected signal or zero).
def main : IO Unit := do
  for mask in [:64] do
    for heard in [:2] do
      for age in [:2] do
        let mut s : Recovery.State := ⟨102,102,102⟩
        for n in [105:113] do
          if n == 105 || (n < 112 && mask.testBit (n-106)) || (n == 112 && heard == 1) then
            s := Recovery.step s ⟨n,102,false,false,false⟩
        let i : Recovery.Input := ⟨0,s.head,true,true,age == 1⟩
        let out := (Recovery.signal s i).getD 0
        IO.println s!"{mask},{heard},{age},{(Recovery.step s i).cursor},{out}"
