(ns chord.ring-test
  (:require [clojure.test :refer [deftest is run-tests testing]]
            [chord.ring :as ring]))

(deftest wraparound-and-endpoints
  (is (ring/in-interval? 60 52 5 64 true))
  (is (ring/in-interval? 0 52 5 64 true))
  (is (ring/in-interval? 5 52 5 64 true))
  (is (not (ring/in-interval? 52 52 5 64 true)))
  (is (not (ring/in-interval? 30 52 5 64 true)))
  (is (not (ring/in-interval? 5 52 5 64)))
  (is (not (ring/in-interval? 1 5 5 64 true))))

(deftest ownership-and-fingers
  (let [reference (ring/make-ring [5 17 38 52])]
    (is (= 5 (ring/owner reference 53)))
    (is (= 17 (ring/successor reference 5)))
    (is (= 52 (ring/predecessor reference 5)))
    (is (= [17 17 17 17 38 38] (ring/fingers reference 5)))))

(deftest local-routing-step
  (let [reference (ring/make-ring [5 17 38 52])
        state {:self 5 :successor 17 :fingers (ring/fingers reference 5) :bits 6}]
    (is (= {:owner 5} (ring/routing-step state 5)))
    (is (= {:owner 17} (ring/routing-step state 10)))
    (is (= {:next 38} (ring/routing-step state 50)))))

(deftest routes-match-independent-owner
  (doseq [[nodes bits] [[[5] 6]
                        [[5 38] 6]
                        [[5 17 38 52] 6]
                        [[0 1 2 60 63] 6]
                        [[3 59 128 200] 8]]]
    (let [reference (ring/make-ring nodes bits)]
      (doseq [entry nodes
              identifier (range (:modulus reference))]
        (testing (str nodes " from " entry " to " identifier)
          (let [{:keys [owner path hops]} (ring/lookup reference entry identifier)]
            (is (= (ring/owner reference identifier) owner))
            (is (= entry (first path)))
            (is (= owner (last path)))
            (is (= (dec (count path)) hops))))))))

(deftest rejects-invalid-rings-and-targets
  (is (thrown? clojure.lang.ExceptionInfo (ring/make-ring [])))
  (is (thrown? clojure.lang.ExceptionInfo (ring/make-ring [5 5])))
  (is (thrown? clojure.lang.ExceptionInfo (ring/make-ring [64])))
  (is (thrown? clojure.lang.ExceptionInfo (ring/make-ring [5] 0)))
  (is (thrown? clojure.lang.ExceptionInfo (ring/owner (ring/make-ring [5]) 64)))
  (is (thrown? clojure.lang.ExceptionInfo (ring/successor (ring/make-ring [5]) 6))))

(deftest hash-is-bounded-and-stable
  (doseq [bits [1 6 64 160 256]]
    (let [identifier (ring/hash-identifier "student:42" bits)]
      (is (= identifier (ring/hash-identifier "student:42" bits)))
      (is (<= 0 identifier))
      (is (< identifier (bigint (.shiftLeft java.math.BigInteger/ONE bits)))))))

(defn -main [& _]
  (let [{:keys [fail error]} (run-tests 'chord.ring-test)]
    (when (pos? (+ fail error))
      (System/exit 1))))
