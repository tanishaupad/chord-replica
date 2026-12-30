(ns chord.ring
  "Pure, immutable Chord ring and reference lookup calculations."
  (:import [java.math BigInteger]
           [java.nio.charset StandardCharsets]
           [java.security MessageDigest]))

(defn- ring-size [bits]
  (when-not (and (integer? bits) (<= 1 bits 256))
    (throw (ex-info "bits must be between 1 and 256" {:bits bits})))
  (bigint (.shiftLeft BigInteger/ONE bits)))

(defn hash-identifier
  "SHA-256 of a UTF-8 string, reduced to the configured 2^m ring."
  ([value] (hash-identifier value 160))
  ([value bits]
   (let [modulus (ring-size bits)
         digest (.digest (MessageDigest/getInstance "SHA-256")
                         (.getBytes ^String value StandardCharsets/UTF_8))]
     (mod (bigint (BigInteger. 1 digest)) modulus))))

(defn in-interval?
  "Clockwise (start,end), or (start,end] when include-end? is true.
   Identical endpoints mean an empty interval, including in a singleton ring."
  ([value start end modulus]
   (in-interval? value start end modulus false))
  ([value start end modulus include-end?]
   (when-not (and (integer? modulus) (<= 2 modulus)
                  (every? #(and (integer? %) (<= 0 %) (< % modulus))
                          [value start end]))
     (throw (ex-info "identifiers must lie in a ring of size at least two"
                     {:value value :start start :end end :modulus modulus})))
   (if (= start end)
     false
     (let [distance (mod (- value start) modulus)
           width (mod (- end start) modulus)]
       (and (pos? distance)
            (if include-end? (<= distance width) (< distance width)))))))

(defn make-ring
  "Create a deterministic reference ring. Live nodes never store this list."
  ([node-ids] (make-ring node-ids 6))
  ([node-ids bits]
   (let [modulus (ring-size bits)
         nodes (vec (sort node-ids))]
     (when (empty? nodes)
       (throw (ex-info "a ring needs at least one node" {})))
     (when-not (every? #(and (integer? %) (<= 0 %) (< % modulus)) nodes)
       (throw (ex-info "node identifier outside ring" {:nodes nodes})))
     (when-not (= (count nodes) (count (distinct nodes)))
       (throw (ex-info "duplicate node identifier" {:nodes nodes})))
     {:bits bits :modulus modulus :nodes nodes})))

(defn- require-node [ring node]
  (let [index (first (keep-indexed (fn [i candidate] (when (= candidate node) i))
                                   (:nodes ring)))]
    (when (nil? index)
      (throw (ex-info "unknown node" {:node node})))
    index))

(defn owner [ring identifier]
  (when-not (and (integer? identifier) (<= 0 identifier) (< identifier (:modulus ring)))
    (throw (ex-info "identifier outside ring" {:identifier identifier})))
  (or (first (filter #(<= identifier %) (:nodes ring)))
      (first (:nodes ring))))

(defn successor [ring node]
  (let [index (require-node ring node)
        nodes (:nodes ring)]
    (nth nodes (mod (inc index) (count nodes)))))

(defn predecessor [ring node]
  (let [index (require-node ring node)
        nodes (:nodes ring)]
    (nth nodes (mod (dec index) (count nodes)))))

(defn fingers [ring node]
  (require-node ring node)
  (mapv (fn [index]
          (owner ring (mod (+ node (bigint (.shiftLeft BigInteger/ONE index)))
                           (:modulus ring))))
        (range (:bits ring))))

(defn routing-step
  "One live node's local choice. State needs :self, :successor, :fingers, and :bits."
  [{:keys [self successor fingers bits]} identifier]
  (let [modulus (ring-size bits)]
    (when-not (and (integer? identifier) (<= 0 identifier) (< identifier modulus))
      (throw (ex-info "identifier outside ring" {:identifier identifier})))
    (cond
      (or (= identifier self) (= successor self)) {:owner self}
      (in-interval? identifier self successor modulus true) {:owner successor}
      :else {:next (or (first (filter #(in-interval? % self identifier modulus)
                                      (reverse fingers)))
                       successor)})))

(defn lookup
  "Route through immutable finger tables; return owner, path, and hop count."
  [ring entry identifier]
  (require-node ring entry)
  (owner ring identifier) ; validate the target before walking
  (loop [current entry
         path [entry]
         remaining (inc (count (:nodes ring)))]
    (when (zero? remaining)
      (throw (ex-info "lookup exceeded ring size" {:path path})))
    (if (= identifier current)
      {:owner current :path path :hops (dec (count path))}
      (let [next-successor (successor ring current)]
        (if (or (= next-successor current)
                (in-interval? identifier current next-successor
                              (:modulus ring) true))
          (let [result-path (if (= next-successor current)
                              path
                              (conj path next-successor))]
            {:owner next-successor :path result-path
             :hops (dec (count result-path))})
          (let [next-node (or (first (filter #(in-interval? % current identifier
                                                           (:modulus ring))
                                             (reverse (fingers ring current))))
                              next-successor)]
            (when (some #{next-node} path)
              (throw (ex-info "lookup encountered a routing cycle"
                              {:path path :next next-node})))
            (recur next-node (conj path next-node) (dec remaining))))))))
