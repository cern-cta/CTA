# SPDX-FileCopyrightText: 2003 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

set(CTATAPEDRAO_LIBRARY_SRCS
  RAOParams.cpp
  RAOManager.cpp
  EnterpriseRAOAlgorithm.cpp
  RAOAlgorithmFactory.cpp
  EnterpriseRAOAlgorithmFactory.cpp
  LinearRAOAlgorithm.cpp
  RandomRAOAlgorithm.cpp
  NonConfigurableRAOAlgorithmFactory.cpp
  ConfigurableRAOAlgorithmFactory.cpp
  RAOAlgorithmFactoryFactory.cpp
  SLTFRAOAlgorithm.cpp
  RAOOptions.cpp
  InterpolationFilePositionEstimator.cpp
  RAOHelpers.cpp
  CTACostHeuristic.cpp
  RAOFile.cpp
  CostHeuristicFactory.cpp
  FilePositionEstimatorFactory.cpp
)

add_library (ctatapedrao SHARED
  ${CTATAPEDRAO_LIBRARY_SRCS})

set_property(TARGET ctatapedrao PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctatapedrao PROPERTY VERSION "${CTA_LIBVERSION}")

target_link_libraries(ctatapedrao ctacommon ctascheduler)

install(TARGETS ctatapedrao DESTINATION ${CMAKE_INSTALL_LIBDIR})

add_library(ctatapedraounittests SHARED
  RAOTest.cpp)

target_link_libraries(ctatapedraounittests PRIVATE ctatapedrao)

set_property(TARGET ctatapedraounittests PROPERTY SOVERSION "${CTA_SOVERSION}")
set_property(TARGET ctatapedraounittests PROPERTY   VERSION "${CTA_LIBVERSION}")

if(CTA_BUILD_TEST_PACKAGES)
  install(TARGETS ctatapedraounittests DESTINATION ${CMAKE_INSTALL_LIBDIR})
endif()
