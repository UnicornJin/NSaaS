#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <string>

#include "mods.hpp"

int main(int argc, char** argv) {
    int repeat = 1;
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--n") == 0 && i + 1 < argc) {
            repeat = std::max(1, std::atoi(argv[++i]));
        }
    }

    int sum = 0;
    for (int i = 0; i < repeat; ++i) {
        sum = mod_01() + mod_02() + mod_03() + mod_04() + mod_05() + mod_06() + mod_07() +
              mod_08() + mod_09() + mod_10();
    }

    std::ofstream out("metrics.json");
    out << "{\n"
        << "  \"sum\": " << sum << ",\n"
        << "  \"modules\": 10,\n"
        << "  \"repeat\": " << repeat << "\n"
        << "}\n";
    out.close();

    std::printf("fixture sum = %d\n", sum);
    std::printf("modules = 10\n");
    std::printf("repeat = %d\n", repeat);
    return 0;
}
