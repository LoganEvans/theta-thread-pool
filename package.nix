# FILENAME: package.nix
{
  llvmPackages_23,
  cmake,
  pkg-config,
  abseil-cpp,
  gbenchmark,
  gtest,
  linuxHeaders,
  theta-queue,
  theta-mutex,
  theta-cmake ? null,
  src,
}:
llvmPackages_23.stdenv.mkDerivation {
  inherit src;
  pname = "theta-thread-pool";
  version = "0.2.0";

  outputs = [ "out" ];

  propagatedBuildInputs = [
    abseil-cpp
    theta-queue
    theta-mutex
  ]
  ++ builtins.filter (x: x != null) [ theta-cmake ];

  buildInputs = [
    abseil-cpp
    gbenchmark
    gtest
    linuxHeaders
    theta-queue
    theta-mutex
  ];

  nativeBuildInputs = [
    cmake
    pkg-config
    llvmPackages_23.bintools
    llvmPackages_23.clang-tools
    llvmPackages_23.llvm
  ];

  dontStrip = true;
  cmakeBuildType = "Release";
  separateDebugInfo = true;

  doCheck = false;
  env = {
    BUILD_BENCHMARK = "OFF";
  };
}
