(ns chord.conformance
  "Machine-readable routing vectors for comparison with the Python oracle."
  (:require [clojure.string :as string]
            [chord.ring :as ring]))

(def cases [[[5] 6]
            [[5 38] 6]
            [[5 17 38 52] 6]
            [[0 1 2 60 63] 6]
            [[3 59 128 200] 8]])

(defn -main [& _]
  (doseq [[case-index [nodes bits]] (map-indexed vector cases)
          :let [reference (ring/make-ring nodes bits)]
          entry nodes
          identifier (range (:modulus reference))]
    (let [{:keys [owner path]} (ring/lookup reference entry identifier)]
      (println (str "route\t" case-index "\t" entry "\t" identifier "\t"
                    owner "\t" (string/join "," path)))
      (let [step (ring/routing-step {:self entry
                                     :successor (ring/successor reference entry)
                                     :fingers (ring/fingers reference entry)
                                     :bits bits}
                                    identifier)]
        (println (str "step\t" case-index "\t" entry "\t" identifier "\t"
                      (if (:owner step) "owner" "next") "\t"
                      (or (:owner step) (:next step)))))))
  (doseq [bits [1 6 64 160 256]
          value ["student:42" "Unicode:λ" "empty-string-next"]]
    (println (str "hash\t" bits "\t" value "\t"
                  (ring/hash-identifier value bits)))))
