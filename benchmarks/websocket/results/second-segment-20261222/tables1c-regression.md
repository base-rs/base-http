
### Bodies, nanoseconds a unit, main against at0

| case | main | at0 | change |
| --- | --- | --- | --- |
| aligned -pool channel-1024 1024 | 1.699e+07 [1.668e+07–1.77e+07] | 1.773e+07 [1.697e+07–1.816e+07] | +4.4% overlap |
| aligned -pool channel-16384 16384 | 4.355e+06 [4.288e+06–4.667e+06] | 4.465e+06 [4.398e+06–4.827e+06] | +2.5% overlap |
| aligned -pool channel-4096 4096 | 7.918e+06 [7.741e+06–8.319e+06] | 8.23e+06 [7.873e+06–8.696e+06] | +3.9% overlap |
| aligned -pool channel-64 64 | 1.984e+08 [1.951e+08–2.015e+08] | 2.028e+08 [2.002e+08–2.084e+08] | +2.2% overlap |
| aligned -pool channel-8192 8192 | 5.435e+06 [5.34e+06–5.494e+06] | 5.387e+06 [5.338e+06–6.074e+06] | -0.9% overlap |
| aligned -pool forward-chunked 0 | 6.754e+06 [6.528e+06–6.982e+06] | 6.694e+06 [6.299e+06–6.807e+06] | -0.9% overlap |
| aligned -pool forward-chunked-8k 0 | 7.448e+06 [7.307e+06–7.648e+06] | 7.432e+06 [7.236e+06–7.748e+06] | -0.2% overlap |
| aligned -pool forward-length 0 | 6.002e+06 [5.662e+06–6.19e+06] | 5.985e+06 [5.721e+06–6.076e+06] | -0.3% overlap |
| aligned -pool read-chunked-64k 16384 | 4.438e+06 [4.189e+06–4.783e+06] | 4.585e+06 [4.278e+06–4.604e+06] | +3.3% overlap |
| aligned -pool read-chunked-64k 65536 | 4.283e+06 [4.117e+06–4.356e+06] | 4.435e+06 [4.032e+06–4.631e+06] | +3.6% overlap |
| aligned -pool read-chunked-8k 16384 | 5.35e+06 [5.128e+06–5.607e+06] | 5.359e+06 [5.144e+06–5.533e+06] | +0.2% overlap |
| aligned -pool read-chunked-8k 65536 | 5.354e+06 [5.106e+06–5.692e+06] | 5.503e+06 [5.083e+06–5.77e+06] | +2.8% overlap |
| aligned -pool read-length 16384 | 4.09e+06 [3.829e+06–4.176e+06] | 4.158e+06 [3.927e+06–4.505e+06] | +1.7% overlap |
| aligned -pool read-length 65536 | 4.133e+06 [3.924e+06–4.246e+06] | 4.041e+06 [3.83e+06–4.316e+06] | -2.2% overlap |
| aligned -pool respond-owned 1024 | 485.5 [453.9–513.3] | 484.2 [476–491] | -0.3% overlap |
| aligned -pool respond-owned 1048576 | 5.274e+05 [4.797e+05–5.366e+05] | 4.885e+05 [4.662e+05–5.46e+05] | -7.4% overlap |
| aligned -pool respond-owned 16777216 | 9.415e+06 [9.238e+06–9.817e+06] | 9.103e+06 [9.082e+06–1.003e+07] | -3.3% overlap |
| aligned -pool respond-owned 65536 | 2849 [2777–2935] | 2897 [2832–2928] | +1.7% overlap |
| aligned -pool respond-shared 1024 | 440 [421.8–467.4] | 438 [426.8–471.7] | -0.5% overlap |
| aligned -pool respond-shared 1048576 | 3.46e+04 [3.396e+04–3.772e+04] | 3.463e+04 [3.386e+04–3.604e+04] | +0.1% overlap |
| aligned -pool respond-shared 16777216 | 9.527e+05 [9.446e+05–1.032e+06] | 9.414e+05 [9.183e+05–1.018e+06] | -1.2% overlap |
| aligned -pool respond-shared 65536 | 2021 [1964–2111] | 2086 [1969–2108] | +3.2% overlap |
| aligned -pool respond-static 1024 | 438.8 [412.3–466.7] | 452.7 [429.5–456.1] | +3.2% overlap |
| aligned -pool respond-static 1048576 | 3.492e+04 [3.366e+04–3.663e+04] | 3.438e+04 [3.339e+04–3.645e+04] | -1.5% overlap |
| aligned -pool respond-static 16777216 | 9.762e+05 [9.138e+05–1.019e+06] | 9.385e+05 [9.128e+05–1.044e+06] | -3.9% overlap |
| aligned -pool respond-static 65536 | 1970 [1935–2078] | 2020 [1973–2042] | +2.5% overlap |
| aligned -pool small-chunked-each 1024 | 8726 [6820–9162] | 7227 [6749–9158] | -17.2% overlap |
| aligned -pool small-chunked-kept 1024 | 675.2 [656.9–684.4] | 697.4 [671.3–710.1] | +3.3% overlap |
| aligned -pool small-length-each 1024 | 8338 [6435–8859] | 8791 [6555–8934] | +5.4% overlap |
| aligned -pool small-length-kept 1024 | 548.6 [530.6–568.3] | 553.1 [531–568] | +0.8% overlap |
| aligned heap channel-1024 1024 | 1.76e+07 [1.695e+07–1.836e+07] | 1.789e+07 [1.766e+07–1.86e+07] | +1.6% overlap |
| aligned heap channel-16384 16384 | 5.05e+06 [4.699e+06–5.206e+06] | 4.958e+06 [4.825e+06–5.207e+06] | -1.8% overlap |
| aligned heap channel-4096 4096 | 7.602e+06 [7.372e+06–7.922e+06] | 7.678e+06 [7.546e+06–8.124e+06] | +1.0% overlap |
| aligned heap channel-64 64 | 1.992e+08 [1.966e+08–2.027e+08] | 2.099e+08 [1.993e+08–2.193e+08] | +5.4% overlap |
| aligned heap channel-8192 8192 | 5.76e+06 [5.585e+06–5.922e+06] | 5.853e+06 [5.722e+06–5.995e+06] | +1.6% overlap |
| aligned heap forward-chunked 0 | 6.535e+06 [6.273e+06–8.242e+06] | 6.837e+06 [6.259e+06–6.937e+06] | +4.6% overlap |
| aligned heap forward-chunked-8k 0 | 7.148e+06 [7.023e+06–7.573e+06] | 7.457e+06 [7.054e+06–8.017e+06] | +4.3% overlap |
| aligned heap forward-length 0 | 5.64e+06 [5.548e+06–5.872e+06] | 5.887e+06 [5.643e+06–6.306e+06] | +4.4% overlap |
| aligned heap read-chunked-64k 16384 | 4.217e+06 [4.158e+06–4.522e+06] | 4.379e+06 [4.272e+06–4.619e+06] | +3.8% overlap |
| aligned heap read-chunked-64k 65536 | 4.232e+06 [4.147e+06–4.274e+06] | 4.388e+06 [4.097e+06–4.592e+06] | +3.7% overlap |
| aligned heap read-chunked-8k 16384 | 5.428e+06 [5.209e+06–5.849e+06] | 5.562e+06 [5.171e+06–5.679e+06] | +2.5% overlap |
| aligned heap read-chunked-8k 65536 | 5.296e+06 [5.165e+06–5.596e+06] | 5.32e+06 [5.244e+06–5.649e+06] | +0.4% overlap |
| aligned heap read-length 16384 | 3.904e+06 [3.727e+06–4.301e+06] | 4.013e+06 [3.729e+06–4.266e+06] | +2.8% overlap |
| aligned heap read-length 65536 | 3.865e+06 [3.759e+06–4.172e+06] | 3.989e+06 [3.795e+06–4.124e+06] | +3.2% overlap |
| aligned heap respond-owned 1024 | 475.9 [454–520.9] | 483.5 [463.3–495.5] | +1.6% overlap |
| aligned heap respond-owned 1048576 | 5.378e+05 [4.749e+05–5.557e+05] | 5.201e+05 [4.744e+05–5.694e+05] | -3.3% overlap |
| aligned heap respond-owned 16777216 | 9.755e+06 [9.249e+06–1.033e+07] | 9.248e+06 [9.138e+06–9.624e+06] | -5.2% overlap |
| aligned heap respond-owned 65536 | 2842 [2705–2880] | 2837 [2723–2935] | -0.2% overlap |
| aligned heap respond-shared 1024 | 443.3 [431.4–473] | 449.7 [432–465] | +1.4% overlap |
| aligned heap respond-shared 1048576 | 3.452e+04 [3.38e+04–3.517e+04] | 3.488e+04 [3.425e+04–3.52e+04] | +1.0% overlap |
| aligned heap respond-shared 16777216 | 1.038e+06 [9.373e+05–1.077e+06] | 1.017e+06 [9.46e+05–1.044e+06] | -2.0% overlap |
| aligned heap respond-shared 65536 | 2083 [1985–2142] | 2010 [1948–2112] | -3.5% overlap |
| aligned heap respond-static 1024 | 437.2 [408.6–471.8] | 446.4 [418.9–452] | +2.1% overlap |
| aligned heap respond-static 1048576 | 3.523e+04 [3.369e+04–3.59e+04] | 3.44e+04 [3.383e+04–3.525e+04] | -2.4% overlap |
| aligned heap respond-static 16777216 | 1.014e+06 [9.242e+05–1.071e+06] | 1.017e+06 [9.267e+05–1.031e+06] | +0.3% overlap |
| aligned heap respond-static 65536 | 2056 [1945–2126] | 2036 [1926–2070] | -1.0% overlap |
| aligned heap small-chunked-each 1024 | 720.4 [690.8–771] | 708.6 [678.5–736.1] | -1.6% overlap |
| aligned heap small-chunked-kept 1024 | 646.5 [617–699.4] | 647.2 [617.6–659.7] | +0.1% overlap |
| aligned heap small-length-each 1024 | 598.4 [554.2–609.4] | 579.3 [540.2–598.5] | -3.2% overlap |
| aligned heap small-length-kept 1024 | 514.9 [482.8–537.4] | 510 [496.5–536.2] | -0.9% overlap |
| default -pool channel-1024 1024 | 1.699e+07 [1.652e+07–1.805e+07] | 1.754e+07 [1.723e+07–1.814e+07] | +3.2% overlap |
| default -pool channel-16384 16384 | 4.415e+06 [4.183e+06–4.513e+06] | 4.38e+06 [4.301e+06–4.528e+06] | -0.8% overlap |
| default -pool channel-4096 4096 | 7.827e+06 [7.611e+06–8.266e+06] | 7.917e+06 [7.847e+06–8.13e+06] | +1.1% overlap |
| default -pool channel-64 64 | 1.943e+08 [1.905e+08–2.124e+08] | 2.064e+08 [2.011e+08–2.121e+08] | +6.3% overlap |
| default -pool channel-8192 8192 | 5.374e+06 [4.992e+06–5.49e+06] | 5.308e+06 [5.293e+06–5.418e+06] | -1.2% overlap |
| default -pool forward-chunked 0 | 6.531e+06 [6.339e+06–6.703e+06] | 6.584e+06 [6.439e+06–6.674e+06] | +0.8% overlap |
| default -pool forward-chunked-8k 0 | 7.385e+06 [7.027e+06–7.857e+06] | 7.343e+06 [7.218e+06–7.464e+06] | -0.6% overlap |
| default -pool forward-length 0 | 5.814e+06 [5.539e+06–6.053e+06] | 5.748e+06 [5.625e+06–6.068e+06] | -1.1% overlap |
| default -pool read-chunked-64k 16384 | 4.393e+06 [4.153e+06–4.521e+06] | 4.343e+06 [4.262e+06–4.597e+06] | -1.1% overlap |
| default -pool read-chunked-64k 65536 | 4.184e+06 [4.093e+06–4.395e+06] | 4.152e+06 [4.079e+06–4.457e+06] | -0.7% overlap |
| default -pool read-chunked-8k 16384 | 5.402e+06 [5.048e+06–5.645e+06] | 5.587e+06 [5.268e+06–6.253e+06] | +3.4% overlap |
| default -pool read-chunked-8k 65536 | 5.308e+06 [5.101e+06–5.556e+06] | 5.328e+06 [5.136e+06–5.542e+06] | +0.4% overlap |
| default -pool read-length 16384 | 4.222e+06 [3.856e+06–4.282e+06] | 4.002e+06 [3.81e+06–4.094e+06] | -5.2% overlap |
| default -pool read-length 65536 | 4.116e+06 [3.858e+06–4.329e+06] | 4.011e+06 [3.772e+06–4.15e+06] | -2.5% overlap |
| default -pool respond-owned 1024 | 464.6 [461.7–524.6] | 477.7 [475.2–487.8] | +2.8% overlap |
| default -pool respond-owned 1048576 | 5.32e+05 [4.688e+05–5.549e+05] | 5.184e+05 [4.622e+05–5.513e+05] | -2.6% overlap |
| default -pool respond-owned 16777216 | 9.311e+06 [9.131e+06–1.01e+07] | 9.374e+06 [8.818e+06–9.668e+06] | +0.7% overlap |
| default -pool respond-owned 65536 | 2792 [2748–2863] | 2836 [2717–2953] | +1.6% overlap |
| default -pool respond-shared 1024 | 430.9 [407.2–444.1] | 445.1 [423.9–452.1] | +3.3% overlap |
| default -pool respond-shared 1048576 | 3.459e+04 [3.314e+04–3.588e+04] | 3.419e+04 [3.368e+04–3.543e+04] | -1.1% overlap |
| default -pool respond-shared 16777216 | 9.733e+05 [9.338e+05–1.055e+06] | 9.978e+05 [9.334e+05–1.077e+06] | +2.5% overlap |
| default -pool respond-shared 65536 | 2019 [1930–2060] | 2031 [2013–2095] | +0.6% overlap |
| default -pool respond-static 1024 | 428.5 [420.9–432.1] | 442.2 [419.7–452.7] | +3.2% overlap |
| default -pool respond-static 1048576 | 3.458e+04 [3.304e+04–3.575e+04] | 3.447e+04 [3.377e+04–3.482e+04] | -0.3% overlap |
| default -pool respond-static 16777216 | 9.446e+05 [9.159e+05–1.044e+06] | 9.709e+05 [9.424e+05–1.047e+06] | +2.8% overlap |
| default -pool respond-static 65536 | 2011 [1949–2042] | 2003 [1966–2083] | -0.4% overlap |
| default -pool small-chunked-each 1024 | 7144 [6726–9106] | 7289 [6889–9154] | +2.0% overlap |
| default -pool small-chunked-kept 1024 | 661.8 [637–713.6] | 668.3 [657.5–692.6] | +1.0% overlap |
| default -pool small-length-each 1024 | 8679 [6408–9174] | 6909 [6627–8654] | -20.4% overlap |
| default -pool small-length-kept 1024 | 530.1 [509.4–571.8] | 537.3 [521.4–553.9] | +1.4% overlap |
| default heap channel-1024 1024 | 1.753e+07 [1.674e+07–1.812e+07] | 1.729e+07 [1.67e+07–1.791e+07] | -1.4% overlap |
| default heap channel-16384 16384 | 4.875e+06 [4.805e+06–5.144e+06] | 4.811e+06 [4.672e+06–4.912e+06] | -1.3% overlap |
| default heap channel-4096 4096 | 7.533e+06 [7.316e+06–7.809e+06] | 7.645e+06 [7.329e+06–7.655e+06] | +1.5% overlap |
| default heap channel-64 64 | 1.992e+08 [1.922e+08–2.026e+08] | 2.011e+08 [1.995e+08–2.121e+08] | +0.9% overlap |
| default heap channel-8192 8192 | 5.761e+06 [5.604e+06–5.842e+06] | 5.806e+06 [5.531e+06–5.994e+06] | +0.8% overlap |
| default heap forward-chunked 0 | 6.596e+06 [6.27e+06–6.762e+06] | 6.691e+06 [6.321e+06–7.095e+06] | +1.4% overlap |
| default heap forward-chunked-8k 0 | 7.276e+06 [6.982e+06–7.518e+06] | 7.546e+06 [7.071e+06–7.94e+06] | +3.7% overlap |
| default heap forward-length 0 | 5.73e+06 [5.594e+06–6.725e+06] | 5.678e+06 [5.496e+06–6.082e+06] | -0.9% overlap |
| default heap read-chunked-64k 16384 | 4.325e+06 [4.093e+06–4.685e+06] | 4.408e+06 [4.128e+06–4.719e+06] | +1.9% overlap |
| default heap read-chunked-64k 65536 | 4.283e+06 [4.077e+06–4.588e+06] | 4.279e+06 [4.171e+06–4.635e+06] | -0.1% overlap |
| default heap read-chunked-8k 16384 | 5.413e+06 [5.241e+06–5.71e+06] | 5.319e+06 [5.249e+06–5.9e+06] | -1.7% overlap |
| default heap read-chunked-8k 65536 | 5.329e+06 [5.182e+06–5.861e+06] | 5.403e+06 [5.169e+06–5.927e+06] | +1.4% overlap |
| default heap read-length 16384 | 3.904e+06 [3.886e+06–4.242e+06] | 3.912e+06 [3.674e+06–4.13e+06] | +0.2% overlap |
| default heap read-length 65536 | 3.831e+06 [3.748e+06–4.048e+06] | 3.904e+06 [3.834e+06–4.259e+06] | +1.9% overlap |
| default heap respond-owned 1024 | 479.4 [455.2–493.2] | 477 [475.4–504.5] | -0.5% overlap |
| default heap respond-owned 1048576 | 5.358e+05 [4.758e+05–5.544e+05] | 5.203e+05 [4.683e+05–5.551e+05] | -2.9% overlap |
| default heap respond-owned 16777216 | 9.282e+06 [8.989e+06–9.731e+06] | 9.221e+06 [9.096e+06–1.012e+07] | -0.7% overlap |
| default heap respond-owned 65536 | 2812 [2738–2922] | 2830 [2701–2848] | +0.6% overlap |
| default heap respond-shared 1024 | 441.6 [430.4–459] | 442 [415–459] | +0.1% overlap |
| default heap respond-shared 1048576 | 3.41e+04 [3.366e+04–3.489e+04] | 3.431e+04 [3.313e+04–3.56e+04] | +0.6% overlap |
| default heap respond-shared 16777216 | 1.007e+06 [9.152e+05–1.045e+06] | 9.492e+05 [9.231e+05–1.008e+06] | -5.7% overlap |
| default heap respond-shared 65536 | 1996 [1914–2050] | 1988 [1910–2068] | -0.4% overlap |
| default heap respond-static 1024 | 428.3 [417.7–449.7] | 434.3 [416.1–461.6] | +1.4% overlap |
| default heap respond-static 1048576 | 3.448e+04 [3.389e+04–3.453e+04] | 3.423e+04 [3.388e+04–3.567e+04] | -0.7% overlap |
| default heap respond-static 16777216 | 9.796e+05 [8.965e+05–1.046e+06] | 9.37e+05 [9.104e+05–1e+06] | -4.3% overlap |
| default heap respond-static 65536 | 2046 [1967–2056] | 1968 [1910–2124] | -3.8% overlap |
| default heap small-chunked-each 1024 | 696.6 [676.1–724.1] | 711.8 [677.6–794.4] | +2.2% overlap |
| default heap small-chunked-kept 1024 | 625.1 [622–638.9] | 619.3 [619–685.4] | -0.9% overlap |
| default heap small-length-each 1024 | 549.7 [526.5–600] | 566.3 [551.9–580.3] | +3.0% overlap |
| default heap small-length-kept 1024 | 492.2 [477.8–521] | 505.3 [474.4–534.9] | +2.7% overlap |

### Session, nanoseconds a message, r20 against at0

| case | r20 | at0 | change |
| --- | --- | --- | --- |
| aligned binary 1024 | 102 [95.68–107.1] | 98.56 [94.83–104.3] | -3.4% overlap |
| aligned binary 1048576 | 9.501e+04 [9.017e+04–1.067e+05] | 9.339e+04 [9.114e+04–1.007e+05] | -1.7% overlap |
| aligned binary 125 | 27.11 [26.2–31.75] | 26.5 [25.78–28.11] | -2.3% overlap |
| aligned binary 16 | 12.98 [12.7–14.95] | 13.1 [12.9–14.45] | +0.9% overlap |
| aligned binary 16384 | 1535 [1452–1738] | 1529 [1431–1560] | -0.4% overlap |
| aligned binary 65536 | 5541 [5048–5893] | 5293 [5096–5771] | -4.5% overlap |
| aligned binary-kept 1024 | 146.9 [133.8–156.3] | 140.2 [132.5–154.1] | -4.5% overlap |
| aligned binary-kept 1048576 | 1.328e+05 [1.261e+05–1.385e+05] | 1.311e+05 [1.292e+05–1.332e+05] | -1.3% overlap |
| aligned binary-kept 125 | 49.91 [46.2–53.53] | 46.56 [45.77–51.8] | -6.7% overlap |
| aligned binary-kept 16 | 34.74 [32.37–39.54] | 33.38 [32.74–35.57] | -3.9% overlap |
| aligned binary-kept 16384 | 2034 [1970–2231] | 2005 [1944–2117] | -1.5% overlap |
| aligned binary-kept 65536 | 7439 [6995–7787] | 7228 [7040–7644] | -2.8% overlap |
| aligned fragmented 1024 | 151.6 [141.9–164.3] | 142 [135.9–162.3] | -6.3% overlap |
| aligned fragmented 1048576 | 1.117e+05 [1.072e+05–1.134e+05] | 1.102e+05 [1.048e+05–1.159e+05] | -1.3% overlap |
| aligned fragmented 125 | 67.75 [65.93–73.85] | 68.01 [63.95–74.96] | +0.4% overlap |
| aligned fragmented 16 | 48.9 [47.2–49.77] | 47.84 [45.67–50.48] | -2.2% overlap |
| aligned fragmented 16384 | 1661 [1569–1724] | 1575 [1530–1693] | -5.1% overlap |
| aligned fragmented 65536 | 7454 [7392–7781] | 7279 [6918–7854] | -2.3% overlap |
| aligned fragmented-text 1024 | 165.7 [158.6–174.2] | 163.6 [158–170.2] | -1.3% overlap |
| aligned fragmented-text 1048576 | 1.115e+05 [1.064e+05–1.162e+05] | 1.09e+05 [1.065e+05–1.153e+05] | -2.2% overlap |
| aligned fragmented-text 125 | 77.65 [75.58–85.99] | 79.25 [76–81.99] | +2.1% overlap |
| aligned fragmented-text 16 | 53.28 [51.35–56.39] | 53.94 [51.93–57.26] | +1.2% overlap |
| aligned fragmented-text 16384 | 1717 [1631–1769] | 1688 [1647–1816] | -1.7% overlap |
| aligned fragmented-text 65536 | 7754 [7269–8343] | 7567 [7500–7849] | -2.4% overlap |
| aligned text 1024 | 110.2 [104.4–113.9] | 104.4 [101.9–110.3] | -5.3% overlap |
| aligned text 1048576 | 1.003e+05 [9.362e+04–1.068e+05] | 9.754e+04 [9.323e+04–1.01e+05] | -2.8% overlap |
| aligned text 125 | 34.1 [33.57–34.76] | 32.8 [32.53–35.2] | -3.8% overlap |
| aligned text 16 | 15.24 [14.42–15.36] | 15.01 [14.58–15.76] | -1.5% overlap |
| aligned text 16384 | 1618 [1497–1627] | 1514 [1455–1597] | -6.4% overlap |
| aligned text 65536 | 5619 [5252–5819] | 5485 [5275–5716] | -2.4% overlap |
| aligned text-kept 1024 | 145.3 [138.5–154.4] | 150.6 [139.7–156.3] | +3.6% overlap |
| aligned text-kept 1048576 | 1.292e+05 [1.243e+05–1.361e+05] | 1.314e+05 [1.237e+05–1.335e+05] | +1.7% overlap |
| aligned text-kept 125 | 53.88 [52.25–56.2] | 55.7 [53.19–61.24] | +3.4% overlap |
| aligned text-kept 16 | 34.96 [34.21–35.28] | 35.09 [33.46–38.88] | +0.4% overlap |
| aligned text-kept 16384 | 2007 [1958–2100] | 2052 [1983–2293] | +2.2% overlap |
| aligned text-kept 65536 | 7395 [7108–7747] | 7516 [7187–7845] | +1.6% overlap |
| aligned text-mixed 1024 | 1020 [1015–1089] | 942.1 [910.1–954.2] | -7.6% apart |
| aligned text-mixed 1048576 | 1.02e+06 [1.001e+06–1.027e+06] | 9.262e+05 [8.906e+05–9.362e+05] | -9.2% apart |
| aligned text-mixed 125 | 158.3 [152.9–160] | 143.7 [142.5–148.2] | -9.3% apart |
| aligned text-mixed 16 | 30.93 [29.88–32.15] | 28.4 [27.43–30.27] | -8.2% overlap |
| aligned text-mixed 16384 | 1.618e+04 [1.593e+04–1.651e+04] | 1.464e+04 [1.418e+04–1.498e+04] | -9.5% apart |
| aligned text-mixed 65536 | 6.37e+04 [6.204e+04–6.535e+04] | 5.658e+04 [5.586e+04–5.792e+04] | -11.2% apart |
| aligned text-mixed-unchecked 1024 | 101.4 [96.62–105.5] | 99.16 [93.37–106.7] | -2.2% overlap |
| aligned text-mixed-unchecked 1048576 | 9.798e+04 [9.439e+04–9.87e+04] | 9.554e+04 [9.046e+04–9.961e+04] | -2.5% overlap |
| aligned text-mixed-unchecked 125 | 27.44 [26.92–28.74] | 27.45 [25.77–28.07] | +0.0% overlap |
| aligned text-mixed-unchecked 16 | 13.58 [13.12–13.97] | 13.8 [12.67–14.6] | +1.6% overlap |
| aligned text-mixed-unchecked 16384 | 1577 [1480–1603] | 1473 [1435–1603] | -6.6% overlap |
| aligned text-mixed-unchecked 65536 | 5434 [5263–5549] | 5139 [5066–5797] | -5.4% overlap |
| aligned text-unchecked 1024 | 101.1 [95.14–108.1] | 98.21 [95.81–103.1] | -2.9% overlap |
| aligned text-unchecked 1048576 | 9.854e+04 [9.288e+04–1.007e+05] | 9.435e+04 [9.088e+04–9.845e+04] | -4.3% overlap |
| aligned text-unchecked 125 | 27.41 [25.64–28.01] | 26.78 [26.27–27.7] | -2.3% overlap |
| aligned text-unchecked 16 | 13.7 [12.94–14.48] | 13.19 [12.97–14.79] | -3.7% overlap |
| aligned text-unchecked 16384 | 1536 [1488–1582] | 1461 [1455–1589] | -4.9% overlap |
| aligned text-unchecked 65536 | 5392 [5212–5591] | 5417 [5129–5511] | +0.5% overlap |
| default binary 1024 | 99.22 [96.08–104.8] | 95.43 [94.32–103.9] | -3.8% overlap |
| default binary 1048576 | 9.592e+04 [9.221e+04–9.935e+04] | 9.182e+04 [8.986e+04–9.711e+04] | -4.3% overlap |
| default binary 125 | 29.11 [28.72–30.44] | 27.19 [25.82–28.16] | -6.6% apart |
| default binary 16 | 14.5 [14.18–15.07] | 13.56 [13.09–13.95] | -6.5% apart |
| default binary 16384 | 1509 [1459–1624] | 1505 [1457–1584] | -0.2% overlap |
| default binary 65536 | 5419 [5031–5667] | 5155 [4990–5736] | -4.9% overlap |
| default binary-kept 1024 | 140.2 [132.4–146.3] | 136 [130.7–152.5] | -3.0% overlap |
| default binary-kept 1048576 | 1.3e+05 [1.264e+05–1.344e+05] | 1.276e+05 [1.231e+05–1.352e+05] | -1.9% overlap |
| default binary-kept 125 | 51.13 [48.91–52.72] | 50.24 [47.44–51.41] | -1.7% overlap |
| default binary-kept 16 | 35.02 [33.57–36.7] | 32.63 [31.6–34.37] | -6.8% overlap |
| default binary-kept 16384 | 2059 [1925–2084] | 2011 [1920–2121] | -2.4% overlap |
| default binary-kept 65536 | 7262 [7138–7506] | 7183 [6882–7502] | -1.1% overlap |
| default fragmented 1024 | 153.1 [145.5–160.3] | 151.2 [143.8–161.5] | -1.2% overlap |
| default fragmented 1048576 | 1.094e+05 [1.042e+05–1.147e+05] | 1.094e+05 [1.049e+05–1.139e+05] | -0.0% overlap |
| default fragmented 125 | 74.99 [70.41–75.78] | 75.46 [71.51–78.26] | +0.6% overlap |
| default fragmented 16 | 56.91 [54.33–58.89] | 55.25 [52.85–56.56] | -2.9% overlap |
| default fragmented 16384 | 1597 [1544–1712] | 1611 [1564–1709] | +0.9% overlap |
| default fragmented 65536 | 7410 [6946–7711] | 7374 [7283–7772] | -0.5% overlap |
| default fragmented-text 1024 | 173.2 [166.8–183.8] | 173.5 [165.7–179.7] | +0.2% overlap |
| default fragmented-text 1048576 | 1.115e+05 [1.084e+05–1.173e+05] | 1.092e+05 [1.064e+05–1.168e+05] | -2.0% overlap |
| default fragmented-text 125 | 90.26 [87.26–92.65] | 89.05 [83.86–90.65] | -1.3% overlap |
| default fragmented-text 16 | 66.28 [65.27–67.69] | 63.71 [61.68–67.64] | -3.9% overlap |
| default fragmented-text 16384 | 1724 [1660–1804] | 1724 [1667–1785] | -0.0% overlap |
| default fragmented-text 65536 | 7540 [7340–8020] | 7428 [7245–7597] | -1.5% overlap |
| default text 1024 | 105 [104.3–110.7] | 105.1 [102.5–113.1] | +0.1% overlap |
| default text 1048576 | 9.866e+04 [9.365e+04–1.013e+05] | 9.867e+04 [9.369e+04–1.016e+05] | +0.0% overlap |
| default text 125 | 35.28 [34.55–37.25] | 33.74 [31.98–34.88] | -4.4% overlap |
| default text 16 | 15.08 [14.61–15.28] | 15.25 [14.79–15.79] | +1.1% overlap |
| default text 16384 | 1520 [1471–1567] | 1508 [1461–1585] | -0.7% overlap |
| default text 65536 | 5583 [5149–5678] | 5403 [5140–5506] | -3.2% overlap |
| default text-kept 1024 | 144.5 [139.5–153] | 150.9 [135.8–162] | +4.4% overlap |
| default text-kept 1048576 | 1.299e+05 [1.267e+05–1.363e+05] | 1.3e+05 [1.246e+05–1.34e+05] | +0.0% overlap |
| default text-kept 125 | 55.75 [54.48–57.9] | 57.2 [54.67–60.61] | +2.6% overlap |
| default text-kept 16 | 35.43 [33.88–36.12] | 35.39 [34.54–36.38] | -0.1% overlap |
| default text-kept 16384 | 2039 [1963–2114] | 2029 [1930–2145] | -0.5% overlap |
| default text-kept 65536 | 7455 [7100–7854] | 7360 [7099–7632] | -1.3% overlap |
| default text-mixed 1024 | 1005 [975.5–1045] | 927.8 [898–954.3] | -7.7% apart |
| default text-mixed 1048576 | 1.003e+06 [9.722e+05–1.041e+06] | 9.24e+05 [9.003e+05–9.356e+05] | -7.8% apart |
| default text-mixed 125 | 155.6 [152.1–163.6] | 140.9 [138.1–144.9] | -9.5% apart |
| default text-mixed 16 | 32.58 [30.66–33.86] | 31.51 [29.29–31.57] | -3.3% overlap |
| default text-mixed 16384 | 1.618e+04 [1.538e+04–1.636e+04] | 1.477e+04 [1.429e+04–1.498e+04] | -8.7% apart |
| default text-mixed 65536 | 6.207e+04 [6.034e+04–6.333e+04] | 5.755e+04 [5.628e+04–5.886e+04] | -7.3% apart |
| default text-mixed-unchecked 1024 | 95.09 [93.28–106.3] | 98.81 [94.03–105.5] | +3.9% overlap |
| default text-mixed-unchecked 1048576 | 9.284e+04 [9.012e+04–9.84e+04] | 9.251e+04 [8.955e+04–1.01e+05] | -0.4% overlap |
| default text-mixed-unchecked 125 | 27.38 [26.59–29.65] | 27.19 [26.33–27.99] | -0.7% overlap |
| default text-mixed-unchecked 16 | 13.77 [12.94–14.09] | 13.61 [13.39–13.98] | -1.2% overlap |
| default text-mixed-unchecked 16384 | 1474 [1418–1578] | 1470 [1423–1600] | -0.3% overlap |
| default text-mixed-unchecked 65536 | 5172 [5012–5576] | 5202 [5016–5664] | +0.6% overlap |
| default text-unchecked 1024 | 98.73 [96.51–106] | 95.74 [90.46–104.4] | -3.0% overlap |
| default text-unchecked 1048576 | 9.588e+04 [8.939e+04–9.726e+04] | 9.192e+04 [9.125e+04–1.025e+05] | -4.1% overlap |
| default text-unchecked 125 | 27.79 [27.35–29.31] | 27.68 [25.58–28.19] | -0.4% overlap |
| default text-unchecked 16 | 13.64 [13.21–13.73] | 13.42 [12.85–14.14] | -1.6% overlap |
| default text-unchecked 16384 | 1495 [1461–1622] | 1452 [1407–1550] | -2.8% overlap |
| default text-unchecked 65536 | 5297 [5001–5793] | 5108 [5085–5604] | -3.6% overlap |

<!-- bodies: n=120 min=-20.4% max=+6.3% apart slower=[] apart faster=0 -->

<!-- session: n=108 min=-11.2% max=+4.4% apart slower=[] apart faster=12 -->
